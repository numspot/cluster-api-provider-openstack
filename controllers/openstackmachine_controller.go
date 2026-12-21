/*
Copyright 2020 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controllers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ipamv1 "sigs.k8s.io/cluster-api/api/ipam/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	conditions "sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/paused"
	"sigs.k8s.io/cluster-api/util/predicates"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/cloud/services/compute"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/cloud/services/loadbalancer"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/cloud/services/networking"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
	controllers "sigs.k8s.io/cluster-api-provider-openstack/pkg/utils/controllers"
	capoerrors "sigs.k8s.io/cluster-api-provider-openstack/pkg/utils/errors"
)

// OpenStackMachineReconciler reconciles a OpenStackMachine object.
type OpenStackMachineReconciler struct {
	Client           client.Client
	APIReader        client.Reader
	Recorder         events.EventRecorder
	WatchFilterValue string
	ScopeFactory     scope.Factory
	CaCertificates   []byte // PEM encoded ca certificates.
}

const (
	waitForClusterInfrastructureReadyDuration = 15 * time.Second
	waitForInstanceBecomeActiveToReconcile    = 60 * time.Second
	waitForBuildingInstanceToReconcile        = 10 * time.Second
	waitingForInstanceCreatedMessage          = "Waiting for instance to be created"
)

// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackmachines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackmachines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines;machines/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=ipam.cluster.x-k8s.io,resources=ipaddressclaims;ipaddressclaims/status,verbs=get;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ipam.cluster.x-k8s.io,resources=ipaddresses;ipaddresses/status,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets;,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackclusteridentities,verbs=get;list;watch

func (r *OpenStackMachineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, reterr error) {
	log := ctrl.LoggerFrom(ctx)

	// Fetch the OpenStackMachine instance.
	openStackMachine := &infrav1.OpenStackMachine{}
	// A cached deleted/recreated source must not authorize its old context or UID.
	err := r.machineAPIReader().Get(ctx, req.NamespacedName, openStackMachine)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	log = log.WithValues("OpenStackMachine", klog.KObj(openStackMachine))
	log.V(4).Info("Reconciling OpenStackMachine")

	if annotations.IsExternallyManaged(openStackMachine) ||
		(r.WatchFilterValue != "" && openStackMachine.Labels[clusterv1.WatchLabel] != r.WatchFilterValue) {
		return ctrl.Result{}, nil
	}

	// Fetch the Machine.
	var machine *clusterv1.Machine
	var cluster *clusterv1.Cluster
	if openStackMachine.Spec.OpenStackClusterRef != nil {
		machine, cluster, err = regionalMachineOwners(ctx, r.machineAPIReader(), openStackMachine)
		if err != nil {
			return ctrl.Result{}, patchRegionalMachineContextFailure(ctx, r.Client, openStackMachine, err, true)
		}
	} else {
		machine, err = util.GetOwnerMachine(ctx, r.Client, openStackMachine.ObjectMeta)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if machine == nil {
		log.Info("Machine controller has not yet set owner reference")
		return ctrl.Result{}, nil
	}

	log = log.WithValues("Machine", klog.KObj(machine))

	// Fetch the Cluster.
	if cluster == nil {
		cluster, err = util.GetClusterFromMetadata(ctx, r.Client, machine.ObjectMeta)
		if err != nil {
			log.Info("Machine is missing cluster label or Cluster does not exist")
			return ctrl.Result{}, nil
		}
	}

	log = log.WithValues("Cluster", klog.KObj(cluster))

	// Initialize the patch helper
	patchHelper, err := patch.NewHelper(openStackMachine, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Always patch the openStackMachine when exiting this function so we can persist any OpenStackMachine changes.
	defer func() {
		if err := patchMachine(ctx, patchHelper, openStackMachine, machine); err != nil {
			result = ctrl.Result{}
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}
	}()

	// Conditions written by CAPO < 0.15 may lack a reason, which makes patching the status fail.
	// This must happen after creating the patch helper so the fix is included in the patch.
	// If updated, requeue so that later the paused condition can be set normally.
	if controllers.EnsureConditionReasons(openStackMachine) {
		return ctrl.Result{RequeueAfter: controllers.ReconcilingRetryTime}, nil
	}

	isPaused, requeue, err := paused.EnsurePausedCondition(ctx, r.Client, cluster, openStackMachine)
	if err != nil {
		return ctrl.Result{}, err
	}
	if isPaused {
		log.Info("OpenStackMachine or linked Cluster is marked as paused. Won't reconcile")
		return ctrl.Result{}, nil
	}
	if requeue {
		return ctrl.Result{RequeueAfter: controllers.ReconcilingRetryTime}, nil
	}

	reader := client.Reader(r.Client)
	if openStackMachine.Spec.OpenStackClusterRef != nil {
		reader = r.machineAPIReader()
	}
	infraCluster, err := selectRegionalMachineContext(ctx, reader, cluster, &openStackMachine.Spec, machine, !openStackMachine.DeletionTimestamp.IsZero(), r.WatchFilterValue)
	if err == nil && openStackMachine.Spec.OpenStackClusterRef != nil {
		err = r.checkRegionalMachineServer(ctx, openStackMachine, infraCluster)
	}
	if err != nil {
		setRegionalMachineContextFailure(openStackMachine, err, true)
		return ctrl.Result{}, err
	}

	log = log.WithValues("OpenStackCluster", klog.KObj(infraCluster))

	clientScope, err := r.ScopeFactory.NewClientScopeFromObject(ctx, r.Client, r.CaCertificates, log, openStackMachine, infraCluster)
	if err != nil {
		if openStackMachine.Spec.OpenStackClusterRef != nil {
			err = &regionalReadError{message: "Failed to create the selected OpenStack client scope.", cause: err}
		}
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    infrav1.OpenStackAuthenticationSucceeded,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.OpenStackAuthenticationFailedReason,
			Message: fmt.Sprintf("Failed to create OpenStack client scope: %v", err),
		})
		return reconcile.Result{}, err
	}
	conditions.Set(openStackMachine, metav1.Condition{
		Type:   infrav1.OpenStackAuthenticationSucceeded,
		Status: metav1.ConditionTrue,
		Reason: infrav1.ReadyConditionReason,
	})
	scope := scope.NewWithLogger(clientScope, log)

	clusterResourceName := fmt.Sprintf("%s-%s", cluster.Namespace, cluster.Name)

	// Handle deleted machines
	if !openStackMachine.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, scope, clusterResourceName, infraCluster, machine, openStackMachine)
	}

	// Handle non-deleted clusters
	return r.reconcileNormal(ctx, scope, clusterResourceName, infraCluster, machine, openStackMachine)
}

func patchMachine(ctx context.Context, patchHelper *patch.Helper, openStackMachine *infrav1.OpenStackMachine, _ *clusterv1.Machine, options ...patch.Option) error {
	// Patch the object, ignoring conflicts on the conditions owned by this controller.
	// Also, if requested, we are adding additional options like e.g. Patch ObservedGeneration when issuing the
	// patch at the end of the reconcile loop.
	options = append(options,
		patch.WithOwnedConditions{Conditions: []string{
			clusterv1.ReadyCondition,
			infrav1.InstanceReadyCondition,
			infrav1.APIServerIngressReadyCondition,
		}},
	)
	return patchHelper.Patch(ctx, openStackMachine, options...)
}

func (r *OpenStackMachineReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager, options controller.Options) error {
	log := ctrl.LoggerFrom(ctx)
	r.APIReader = mgr.GetAPIReader()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &infrav1.OpenStackMachine{}, regionalMachineContextIndex, regionalMachineContextKeys); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(options).
		For(&infrav1.OpenStackMachine{}).
		Watches(
			&clusterv1.Machine{},
			handler.EnqueueRequestsFromMapFunc(util.MachineToInfrastructureMapFunc(infrav1.SchemeGroupVersion.WithKind("OpenStackMachine"))),
		).
		WithEventFilter(predicates.ResourceHasFilterLabel(mgr.GetScheme(), ctrl.LoggerFrom(ctx), r.WatchFilterValue)).
		WithEventFilter(predicates.ResourceIsNotExternallyManaged(mgr.GetScheme(), log)).
		Watches(
			&clusterv1.Cluster{},
			handler.EnqueueRequestsFromMapFunc(r.requeueOpenStackMachinesForUnpausedCluster(ctx)),
			builder.WithPredicates(predicates.ClusterPausedTransitionsOrInfrastructureProvisioned(mgr.GetScheme(), log)),
		).
		// Regional parents may appear, become ready, unpause or start deletion
		// independently of the canonical CAPI infrastructure readiness latch.
		Watches(
			&infrav1.OpenStackCluster{},
			handler.EnqueueRequestsFromMapFunc(r.OpenStackClusterToOpenStackMachines(ctx)),
		).
		Watches(
			&ipamv1.IPAddressClaim{},
			handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &infrav1.OpenStackMachine{}),
		).
		Watches(
			&infrav1alpha1.OpenStackServer{},
			handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &infrav1.OpenStackMachine{}),
			builder.WithPredicates(OpenStackServerStatusReportable(log)),
		).
		Complete(r)
}

func (r *OpenStackMachineReconciler) reconcileDelete(ctx context.Context, scope *scope.WithLogger, clusterResourceName string, openStackCluster *infrav1.OpenStackCluster, machine *clusterv1.Machine, openStackMachine *infrav1.OpenStackMachine) (ctrl.Result, error) { //nolint:unparam
	scope.Logger().Info("Reconciling Machine delete")

	computeService, err := compute.NewService(scope)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Nothing to do if the cluster infrastructure was never provisioned because no machine resources were created.
	// Only nil refs can use this shortcut: selected-parent status cannot prove native server absence.
	if openStackMachine.Spec.OpenStackClusterRef == nil && (openStackCluster.Status.Initialization == nil || !openStackCluster.Status.Initialization.Provisioned || openStackCluster.Status.Network == nil) {
		// The finalizer should not have been added yet in this case,
		// but the following handles the upgrade case.
		controllerutil.RemoveFinalizer(openStackMachine, infrav1.MachineFinalizer)
		return ctrl.Result{}, nil
	}

	machineServer, err := r.getMachineServer(ctx, openStackMachine)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}

	if machineServer != nil && openStackMachine.Spec.OpenStackClusterRef != nil {
		if err := validateRegionalMachineServer(machineServer, openStackMachine, openStackCluster); err != nil {
			return ctrl.Result{}, err
		}
	}

	var instanceStatus *compute.InstanceStatus
	if machineServer != nil && machineServer.Status.InstanceID != nil {
		instanceStatus, err = computeService.GetInstanceStatus(*machineServer.Status.InstanceID)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	if util.IsControlPlaneMachine(machine) {
		if err := removeAPIServerEndpoint(scope, openStackCluster, openStackMachine, instanceStatus, clusterResourceName); err != nil {
			return ctrl.Result{}, err
		}
	}

	if machineServer != nil {
		scope.Logger().Info("Deleting server", "name", machineServer.Name)
		var deleteOptions []client.DeleteOption
		if openStackMachine.Spec.OpenStackClusterRef != nil {
			deleteOptions = append(deleteOptions, client.Preconditions{UID: &machineServer.UID, ResourceVersion: &machineServer.ResourceVersion})
		}
		if err := r.Client.Delete(ctx, machineServer, deleteOptions...); err != nil {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    infrav1.InstanceReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  infrav1.InstanceDeleteFailedReason,
				Message: fmt.Sprintf("Deleting instance failed: %v", err),
			})
			return ctrl.Result{}, err
		}
		// Wait for the OpenStackServer to be fully deleted before
		// removing the OpenStackMachine finalizer. The watch on
		// OpenStackServer delete events will trigger a reconcile.
		scope.Logger().Info("Waiting for server to be deleted before removing finalizer")
		return ctrl.Result{RequeueAfter: waitForClusterInfrastructureReadyDuration}, nil
	}

	controllerutil.RemoveFinalizer(openStackMachine, infrav1.MachineFinalizer)
	scope.Logger().Info("Reconciled Machine delete successfully")
	return ctrl.Result{}, nil
}

func removeAPIServerEndpoint(scope *scope.WithLogger, openStackCluster *infrav1.OpenStackCluster, openStackMachine *infrav1.OpenStackMachine, instanceStatus *compute.InstanceStatus, clusterResourceName string) error {
	if openStackCluster.Spec.APIServer.GetManagedLoadBalancer().IsEnabled() {
		loadBalancerService, err := loadbalancer.NewService(scope)
		if err != nil {
			return err
		}

		err = loadBalancerService.DeleteLoadBalancerMember(openStackCluster, openStackMachine, clusterResourceName)
		if err != nil {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    infrav1.APIServerIngressReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  infrav1.LoadBalancerMemberErrorReason,
				Message: fmt.Sprintf("Machine could not be removed from load balancer: %v", err),
			})
			return err
		}
		return nil
	}

	// XXX(mdbooth): This looks wrong to me. Surely we should only ever
	// disassociate the floating IP here. I would expect the API server
	// floating IP to be created and deleted with the cluster. And if the
	// delete behaviour is correct, we leak it if the instance was
	// previously deleted.
	if openStackCluster.Spec.APIServer.GetFloatingIP() == nil && instanceStatus != nil {
		instanceNS, err := instanceStatus.NetworkStatus()
		if err != nil {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    clusterv1.ReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  infrav1.OpenStackErrorReason,
				Message: fmt.Sprintf("get network status for OpenStack instance %s with ID %s: %v", instanceStatus.Name(), instanceStatus.ID(), err),
			})
			return nil
		}

		networkingService, err := networking.NewService(scope)
		if err != nil {
			return err
		}

		addresses := instanceNS.Addresses()
		for _, address := range addresses {
			if address.Type == corev1.NodeExternalIP {
				if err = networkingService.DeleteFloatingIP(openStackMachine, address.Address); err != nil {
					conditions.Set(openStackMachine, metav1.Condition{
						Type:    infrav1.APIServerIngressReadyCondition,
						Status:  metav1.ConditionFalse,
						Reason:  infrav1.FloatingIPErrorReason,
						Message: fmt.Sprintf("Deleting floating IP failed: %v", err),
					})
					return fmt.Errorf("delete floating IP %q: %w", address.Address, err)
				}
			}
		}
	}

	return nil
}

// GetPortIDs returns a list of port IDs from a list of PortStatus.
func GetPortIDs(ports []infrav1.PortStatus) []string {
	portIDs := make([]string, len(ports))
	for i, port := range ports {
		portIDs[i] = port.ID
	}
	return portIDs
}

func (r *OpenStackMachineReconciler) reconcileNormal(ctx context.Context, scope *scope.WithLogger, clusterResourceName string, openStackCluster *infrav1.OpenStackCluster, machine *clusterv1.Machine, openStackMachine *infrav1.OpenStackMachine) (_ ctrl.Result, reterr error) {
	var err error

	if openStackCluster.Status.Initialization == nil || !openStackCluster.Status.Initialization.Provisioned {
		scope.Logger().Info("Cluster infrastructure is not ready yet, re-queuing machine")
		conditions.Set(openStackMachine, metav1.Condition{
			Type:   infrav1.InstanceReadyCondition,
			Status: metav1.ConditionFalse,
			Reason: infrav1.WaitingForClusterInfrastructureReason,
		})
		return ctrl.Result{RequeueAfter: waitForClusterInfrastructureReadyDuration}, nil
	}

	// Make sure bootstrap data is available and populated.
	if machine.Spec.Bootstrap.DataSecretName == nil {
		scope.Logger().Info("Bootstrap data secret reference is not yet available")
		conditions.Set(openStackMachine, metav1.Condition{
			Type:   infrav1.InstanceReadyCondition,
			Status: metav1.ConditionFalse,
			Reason: infrav1.WaitingForBootstrapDataReason,
		})
		return ctrl.Result{}, nil
	}

	if controllerutil.AddFinalizer(openStackMachine, infrav1.MachineFinalizer) {
		return ctrl.Result{}, nil
	}

	scope.Logger().Info("Reconciling Machine")

	machineServer, err := r.reconcileMachineServer(ctx, scope, openStackMachine, openStackCluster, machine)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Reconcile machine state early to propagate any errors from the OpenStackServer
	// (e.g., image not found, instance creation failed) to the OpenStackMachine.
	// This must happen before checking server readiness to ensure error states are visible.
	result := r.reconcileMachineState(scope, openStackMachine, machine, machineServer)
	if result != nil {
		return *result, nil
	}

	// At this point the instance is ACTIVE. We can proceed with the rest of the reconciliation.

	computeService, err := compute.NewService(scope)
	if err != nil {
		return ctrl.Result{}, err
	}

	// instanceStatus is required for the API server load balancer and floating IP reconciliation
	// when Octavia is enabled.
	var instanceStatus *compute.InstanceStatus
	if instanceStatus, err = computeService.GetInstanceStatus(*machineServer.Status.InstanceID); err != nil {
		return ctrl.Result{}, err
	}

	if instanceStatus == nil {
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    infrav1.InstanceReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceDeletedReason,
			Message: infrav1.ServerUnexpectedDeletedMessage,
		})
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceDeletedReason,
			Message: infrav1.ServerUnexpectedDeletedMessage,
		})
		return ctrl.Result{}, nil
	}

	instanceNS, err := instanceStatus.NetworkStatus()
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("get network status: %w", err)
	}

	addresses := instanceNS.Addresses()

	// For OpenShift and likely other systems, a node joins the cluster if the CSR generated by kubelet with the node name is approved.
	// The approval happens if the Machine InternalDNS matches the node name. The in-tree provider used the server name for the node name.
	// Let's add the server name as the InternalDNS to keep getting CSRs of nodes upgraded from in-tree provider approved.
	addresses = append(addresses, corev1.NodeAddress{
		Type:    corev1.NodeInternalDNS,
		Address: instanceStatus.Name(),
	})
	openStackMachine.Status.Addresses = addresses

	if util.IsControlPlaneMachine(machine) {
		err = r.reconcileAPIServerLoadBalancer(scope, openStackCluster, openStackMachine, instanceStatus, instanceNS, clusterResourceName)
		if err != nil {
			return ctrl.Result{}, err
		}

		conditions.Set(openStackMachine, metav1.Condition{
			Type:   infrav1.APIServerIngressReadyCondition,
			Status: metav1.ConditionTrue,
			Reason: infrav1.ReadyConditionReason,
		})
	}

	scope.Logger().Info("Reconciled OpenStackMachine create successfully")
	return ctrl.Result{}, nil
}

// reconcileMachineState updates the conditions of the OpenStackMachine instance based on the instance state
// and sets the ProviderID and Ready fields when the instance is active.
// It returns a reconcile request if the instance is not yet active or in an error state.
func (r *OpenStackMachineReconciler) reconcileMachineState(scope *scope.WithLogger, openStackMachine *infrav1.OpenStackMachine, _ *clusterv1.Machine, openStackServer *infrav1alpha1.OpenStackServer) *ctrl.Result {
	// Handle the case where the instance state is not yet available.
	// This can happen when the server is still being created or when
	// there was an error during resource resolution (e.g., image not found).
	if openStackServer.Status.InstanceState == nil {
		scope.Logger().Info("Waiting for OpenStackServer instance state", "OpenStackServer", klog.KObj(openStackServer))

		if condition := meta.FindStatusCondition(openStackServer.Status.Conditions, infrav1.InstanceReadyCondition); condition != nil && condition.Status == metav1.ConditionFalse {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    infrav1.InstanceReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  condition.Reason,
				Message: condition.Message,
			})
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    clusterv1.ReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  condition.Reason,
				Message: condition.Message,
			})
			return &ctrl.Result{RequeueAfter: waitForBuildingInstanceToReconcile}
		}

		conditions.Set(openStackMachine, metav1.Condition{
			Type:    infrav1.InstanceReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceNotReadyReason,
			Message: waitingForInstanceCreatedMessage,
		})
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceNotReadyReason,
			Message: waitingForInstanceCreatedMessage,
		})
		return &ctrl.Result{RequeueAfter: waitForBuildingInstanceToReconcile}
	}

	switch *openStackServer.Status.InstanceState {
	case infrav1.InstanceStateActive:
		scope.Logger().Info("Machine instance state is ACTIVE", "id", openStackServer.Status.InstanceID)
		conditions.Set(openStackMachine, metav1.Condition{
			Type:   infrav1.InstanceReadyCondition,
			Status: metav1.ConditionTrue,
			Reason: infrav1.ReadyConditionReason,
		})

		// Set properties required by CAPI machine controller
		var region string
		if openStackMachine.Spec.IdentityRef != nil {
			region = openStackMachine.Spec.IdentityRef.Region
		}
		openStackMachine.Spec.ProviderID = ptr.To(fmt.Sprintf("openstack://%s/%s", region, *openStackServer.Status.InstanceID))
		openStackMachine.Status.InstanceID = openStackServer.Status.InstanceID

		// Set initialization.provisioned to true when initial infrastructure provisioning is complete.
		// This field should only be set once and never changed afterward, as per CAPI v1beta2 contract.
		// We set it here when the machine becomes ACTIVE for the first time.
		if openStackMachine.Status.Initialization == nil {
			openStackMachine.Status.Initialization = &infrav1.MachineInitialization{}
		}
		if !openStackMachine.Status.Initialization.Provisioned {
			openStackMachine.Status.Initialization.Provisioned = true
			scope.Logger().Info("Initial machine infrastructure provisioning completed")
		}

		// Set the Ready condition to True when infrastructure is ready.
		// This condition surfaces into Machine's status.conditions[InfrastructureReady].
		// It reflects the current operational state of the machine infrastructure.
		conditions.Set(openStackMachine, metav1.Condition{
			Type:   clusterv1.ReadyCondition,
			Status: metav1.ConditionTrue,
			Reason: infrav1.ReadyConditionReason,
		})
	case infrav1.InstanceStateError:
		scope.Logger().Info("Machine instance state is ERROR", "id", openStackServer.Status.InstanceID)
		errorMessage := "Instance is in ERROR state"
		if condition := meta.FindStatusCondition(openStackServer.Status.Conditions, infrav1.InstanceReadyCondition); condition != nil && condition.Message != "" {
			errorMessage = condition.Message
		}
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    infrav1.InstanceReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceStateErrorReason,
			Message: errorMessage,
		})
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceStateErrorReason,
			Message: errorMessage,
		})
		return &ctrl.Result{RequeueAfter: waitForInstanceBecomeActiveToReconcile}
	case infrav1.InstanceStateDeleted:
		// we should avoid further actions for DELETED VM
		scope.Logger().Info("Machine instance state is DELETED, no actions")
		conditions.Set(openStackMachine, metav1.Condition{
			Type:   infrav1.InstanceReadyCondition,
			Status: metav1.ConditionFalse,
			Reason: infrav1.InstanceDeletedReason,
		})
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceDeletedReason,
			Message: "Instance has been deleted",
		})
		return &ctrl.Result{}
	case infrav1.InstanceStateBuild, infrav1.InstanceStateUndefined:
		scope.Logger().Info("Waiting for instance to become ACTIVE", "id", openStackServer.Status.InstanceID, "status", openStackServer.Status.InstanceState)
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.InstanceNotReadyReason,
			Message: "Instance is building",
		})
		return &ctrl.Result{RequeueAfter: waitForBuildingInstanceToReconcile}
	default:
		// The other state is normal (for example, migrating, shutoff) but we don't want to proceed until it's ACTIVE
		// due to potential conflict or unexpected actions
		scope.Logger().Info("Waiting for instance to become ACTIVE", "id", openStackServer.Status.InstanceID, "status", openStackServer.Status.InstanceState)
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    infrav1.InstanceReadyCondition,
			Status:  metav1.ConditionUnknown,
			Reason:  infrav1.InstanceNotReadyReason,
			Message: fmt.Sprintf("Instance state is not handled: %v", ptr.Deref(openStackServer.Status.InstanceState, infrav1.InstanceStateUndefined)),
		})
		conditions.Set(openStackMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionUnknown,
			Reason:  infrav1.InstanceNotReadyReason,
			Message: fmt.Sprintf("Instance state is: %v", ptr.Deref(openStackServer.Status.InstanceState, infrav1.InstanceStateUndefined)),
		})

		return &ctrl.Result{RequeueAfter: waitForInstanceBecomeActiveToReconcile}
	}
	return nil
}

func (r *OpenStackMachineReconciler) getMachineServer(ctx context.Context, openStackMachine *infrav1.OpenStackMachine) (*infrav1alpha1.OpenStackServer, error) {
	machineServer := &infrav1alpha1.OpenStackServer{}
	machineServerName := client.ObjectKey{
		Namespace: openStackMachine.Namespace,
		Name:      openStackMachine.Name,
	}
	reader := client.Reader(r.Client)
	if openStackMachine.Spec.OpenStackClusterRef != nil {
		reader = r.machineAPIReader()
	}
	err := reader.Get(ctx, machineServerName, machineServer)
	if err != nil {
		if openStackMachine.Spec.OpenStackClusterRef != nil {
			return nil, &regionalReadError{message: "Cannot read the selected Machine's native server.", cause: err}
		}
		return nil, err
	}
	if openStackMachine.Spec.OpenStackClusterRef != nil && !regionalServerOwnedBy(machineServer, openStackMachine) {
		return nil, fmt.Errorf("%w: native server owner UID does not match the OpenStackMachine", errRegionalMachineContext)
	}
	return machineServer, nil
}

// openStackMachineSpecToOpenStackServerSpec converts an OpenStackMachineSpec to an OpenStackServerSpec.
// It returns the OpenStackServerSpec object and an error if there is any.
func openStackMachineSpecToOpenStackServerSpec(openStackMachineSpec *infrav1.OpenStackMachineSpec, identityRef infrav1.OpenStackIdentityReference, tags []string, failureDomain string, userDataRef *corev1.LocalObjectReference, defaultSecGroup *string, openStackCluster *infrav1.OpenStackCluster) (*infrav1alpha1.OpenStackServerSpec, error) {
	return openStackMachineSpecToOpenStackServerSpecWithSubnetSelection(openStackMachineSpec, identityRef, tags, failureDomain, userDataRef, defaultSecGroup, openStackCluster, true)
}

func openStackMachineSpecToOpenStackServerSpecWithSubnetSelection(openStackMachineSpec *infrav1.OpenStackMachineSpec, identityRef infrav1.OpenStackIdentityReference, tags []string, failureDomain string, userDataRef *corev1.LocalObjectReference, defaultSecGroup *string, openStackCluster *infrav1.OpenStackCluster, useFailureDomainSubnetMapping bool) (*infrav1alpha1.OpenStackServerSpec, error) {
	// Determine default network ID if the cluster status exposes one.
	var defaultNetworkID string
	if openStackCluster != nil {
		clusterNetwork := openStackCluster.Status.Network
		if clusterNetwork != nil {
			defaultNetworkID = clusterNetwork.ID
		}
	}
	// If no cluster network is available AND the machine spec did not define any ports with a network, we cannot choose a network.
	if defaultNetworkID == "" && len(openStackMachineSpec.Ports) == 0 {
		return nil, capoerrors.Terminal(infrav1.InvalidMachineSpecReason, "no network configured: cluster network is missing and machine spec does not define ports with a network")
	}

	var serverFlavor *string
	var serverFlavorID *string

	if openStackMachineSpec.Flavor.ID != nil {
		serverFlavorID = (*string)(openStackMachineSpec.Flavor.ID)
	}
	if openStackMachineSpec.Flavor.Filter != nil && openStackMachineSpec.Flavor.Filter.Name != nil {
		serverFlavor = (*string)(openStackMachineSpec.Flavor.Filter.Name)
	}

	openStackServerSpec := &infrav1alpha1.OpenStackServerSpec{
		AdditionalBlockDevices:            openStackMachineSpec.AdditionalBlockDevices,
		ConfigDrive:                       openStackMachineSpec.ConfigDrive,
		Flavor:                            serverFlavor,
		FlavorID:                          serverFlavorID,
		IdentityRef:                       identityRef,
		Image:                             openStackMachineSpec.Image,
		RootVolume:                        openStackMachineSpec.RootVolume,
		ServerMetadata:                    openStackMachineSpec.ServerMetadata,
		SSHKeyName:                        openStackMachineSpec.SSHKeyName,
		ServerGroup:                       openStackMachineSpec.ServerGroup,
		SchedulerHintAdditionalProperties: openStackMachineSpec.SchedulerHintAdditionalProperties,
	}

	if len(tags) > 0 {
		openStackServerSpec.Tags = tags
	}

	if failureDomain != "" {
		openStackServerSpec.AvailabilityZone = &failureDomain
	}

	if userDataRef != nil {
		openStackServerSpec.UserDataRef = userDataRef
	}

	if openStackMachineSpec.Trunk {
		openStackServerSpec.Trunk = ptr.To(true)
	}

	if openStackMachineSpec.FloatingIPPoolRef != nil {
		openStackServerSpec.FloatingIPPoolRef = openStackMachineSpec.FloatingIPPoolRef
	}

	// If not ports are provided we create one.
	// Ports must have a network so if none is provided we use the default network.
	// Deep-copy the ports so in-place mutations below (Network injection, SecurityGroups
	// merge) do not modify the original OpenStackMachineSpec referenced by the patchHelper
	// baseline, which would cause a spurious spec-immutability webhook rejection.
	var serverPorts []infrav1.PortOpts
	if len(openStackMachineSpec.Ports) == 0 {
		serverPorts = make([]infrav1.PortOpts, 1)
	} else {
		serverPorts = make([]infrav1.PortOpts, len(openStackMachineSpec.Ports))
		for i, p := range openStackMachineSpec.Ports {
			serverPorts[i] = *p.DeepCopy()
		}
	}

	var clusterSubnets []infrav1.FixedIP
	needsDefaultNetwork := false
	for _, port := range serverPorts {
		if port.Network == nil && defaultNetworkID != "" {
			needsDefaultNetwork = true
			break
		}
	}
	if needsDefaultNetwork {
		var err error
		if useFailureDomainSubnetMapping {
			clusterSubnets, err = clusterSubnetsForFailureDomain(openStackCluster, failureDomain)
		} else {
			clusterSubnets = legacyClusterSubnets(openStackCluster)
		}
		if err != nil {
			return nil, err
		}
	}

	for i := range serverPorts {
		serverPort := &serverPorts[i]
		// Only inject the default network when we actually have an ID.
		if serverPort.Network == nil && defaultNetworkID != "" {
			serverPort.Network = &infrav1.NetworkParam{
				ID: &openStackCluster.Status.Network.ID,
			}
			serverPort.FixedIPs = clusterSubnets
		}
		// Only inject the default SG when portSecurity is not disabled,
		// there are no SGs passed by user and defaultSecGroup is set
		portSecurityEnabled := serverPort.EnablePortSecurity == nil || *serverPort.EnablePortSecurity
		if portSecurityEnabled && len(serverPort.SecurityGroups) == 0 && defaultSecGroup != nil {
			serverPort.SecurityGroups = []infrav1.SecurityGroupParam{
				{
					ID: defaultSecGroup,
				},
			}
		}
		if len(openStackMachineSpec.SecurityGroups) > 0 {
			serverPort.SecurityGroups = append(serverPort.SecurityGroups, openStackMachineSpec.SecurityGroups...)
		}
	}
	openStackServerSpec.Ports = serverPorts

	return openStackServerSpec, nil
}

func clusterSubnetsForFailureDomain(openStackCluster *infrav1.OpenStackCluster, failureDomain string) ([]infrav1.FixedIP, error) {
	var clusterSubnets []infrav1.FixedIP
	for i := range openStackCluster.Spec.FailureDomainSubnets {
		subnet := &openStackCluster.Spec.FailureDomainSubnets[i]
		if subnet.FailureDomain == failureDomain {
			clusterSubnets = append(clusterSubnets, infrav1.FixedIP{Subnet: &subnet.Subnet})
		}
	}
	if len(clusterSubnets) > 1 {
		return nil, capoerrors.Terminal(infrav1.InvalidMachineSpecReason, fmt.Sprintf("more than one cluster subnet is mapped to failure domain %q", failureDomain))
	}
	if len(openStackCluster.Spec.FailureDomainSubnets) > 0 {
		if len(clusterSubnets) == 0 {
			if failureDomain == "" {
				legacySubnets := legacyClusterSubnets(openStackCluster)
				if len(legacySubnets) > 0 {
					return legacySubnets, nil
				}
				return nil, capoerrors.Terminal(infrav1.InvalidMachineSpecReason, "cluster subnets are mapped to failure domains but the machine has no failure domain or legacy subnet fallback")
			}
			return nil, capoerrors.Terminal(infrav1.InvalidMachineSpecReason, fmt.Sprintf("no cluster subnet is mapped to failure domain %q", failureDomain))
		}
		return clusterSubnets, nil
	}
	return legacyClusterSubnets(openStackCluster), nil
}

func legacyClusterSubnets(openStackCluster *infrav1.OpenStackCluster) []infrav1.FixedIP {
	if openStackCluster.Spec.PrimarySubnet != nil {
		return []infrav1.FixedIP{{Subnet: openStackCluster.Spec.PrimarySubnet}}
	}
	if len(openStackCluster.Spec.Subnets) > 0 {
		clusterSubnets := make([]infrav1.FixedIP, len(openStackCluster.Spec.Subnets))
		for idx := range openStackCluster.Spec.Subnets {
			clusterSubnets[idx] = infrav1.FixedIP{Subnet: &openStackCluster.Spec.Subnets[idx]}
		}
		return clusterSubnets
	}
	return nil
}

// reconcileMachineServer reconciles the OpenStackServer object for the OpenStackMachine.
// It returns the OpenStackServer object. The caller should check the server status
// using reconcileMachineState to handle different server states appropriately.
func (r *OpenStackMachineReconciler) reconcileMachineServer(ctx context.Context, scope *scope.WithLogger, openStackMachine *infrav1.OpenStackMachine, openStackCluster *infrav1.OpenStackCluster, machine *clusterv1.Machine) (*infrav1alpha1.OpenStackServer, error) {
	server, err := r.getOrCreateMachineServer(ctx, openStackCluster, openStackMachine, machine)
	if err != nil {
		// If an error occurs while getting or creating the OpenStackServer,
		// we won't requeue the request so reconcileNormal can add conditions to the OpenStackMachine
		// and we can see the error in the logs.
		scope.Logger().Error(err, "Failed to get or create OpenStackServer")
		return server, err
	}
	return server, nil
}

// getOrCreateMachineServer gets or creates the OpenStackServer object for the OpenStackMachine.
// It returns the OpenStackServer object and an error if there is any.
func (r *OpenStackMachineReconciler) getOrCreateMachineServer(ctx context.Context, openStackCluster *infrav1.OpenStackCluster, openStackMachine *infrav1.OpenStackMachine, machine *clusterv1.Machine) (*infrav1alpha1.OpenStackServer, error) {
	if machine.Spec.Bootstrap.DataSecretName == nil {
		return nil, errors.New("error retrieving bootstrap data: linked Machine's bootstrap.dataSecretName is nil")
	}
	userDataRef := &corev1.LocalObjectReference{
		Name: *machine.Spec.Bootstrap.DataSecretName,
	}

	var failureDomain string
	if machine.Spec.FailureDomain != "" {
		failureDomain = machine.Spec.FailureDomain
	}
	machineServer, err := r.getMachineServer(ctx, openStackMachine)

	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	if err == nil && openStackMachine.Spec.OpenStackClusterRef != nil {
		if err := validateRegionalMachineServer(machineServer, openStackMachine, openStackCluster); err != nil {
			return nil, err
		}
	}
	if apierrors.IsNotFound(err) {
		// Use credentials from the machine object by default, falling back to cluster credentials.
		identityRef := func() infrav1.OpenStackIdentityReference {
			if openStackMachine.Spec.IdentityRef != nil {
				return *openStackMachine.Spec.IdentityRef
			}
			return openStackCluster.Spec.IdentityRef
		}()
		machineServerSpec, err := openStackMachineSpecToOpenStackServerSpec(&openStackMachine.Spec, identityRef, compute.InstanceTags(&openStackMachine.Spec, openStackCluster), failureDomain, userDataRef, getManagedSecurityGroup(openStackCluster, machine), openStackCluster)
		if err != nil {
			return nil, err
		}
		machineServer = &infrav1alpha1.OpenStackServer{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					clusterv1.ClusterNameLabel: machine.Labels[clusterv1.ClusterNameLabel],
				},
				Name:      openStackMachine.Name,
				Namespace: openStackMachine.Namespace,
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: infrav1.SchemeGroupVersion.String(),
						Kind:       openStackMachineKind,
						Name:       openStackMachine.Name,
						UID:        openStackMachine.UID,
					},
				},
			},
			Spec: *machineServerSpec,
		}

		if err := r.Client.Create(ctx, machineServer); err != nil {
			return nil, fmt.Errorf("failed to create machine server: %w", err)
		}
	}
	return machineServer, nil
}

func (r *OpenStackMachineReconciler) reconcileAPIServerLoadBalancer(scope *scope.WithLogger, openStackCluster *infrav1.OpenStackCluster, openStackMachine *infrav1.OpenStackMachine, instanceStatus *compute.InstanceStatus, instanceNS *compute.InstanceNetworkStatus, clusterResourceName string) error {
	scope.Logger().Info("Reconciling APIServerLoadBalancer")
	computeService, err := compute.NewService(scope)
	if err != nil {
		return err
	}

	networkingService, err := networking.NewService(scope)
	if err != nil {
		return err
	}

	if openStackCluster.Spec.APIServer.GetManagedLoadBalancer().IsEnabled() {
		err = r.reconcileLoadBalancerMember(scope, openStackCluster, openStackMachine, instanceNS, clusterResourceName)
		if err != nil {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    infrav1.APIServerIngressReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  infrav1.LoadBalancerMemberErrorReason,
				Message: fmt.Sprintf("Reconciling load balancer member failed: %v", err),
			})
			return fmt.Errorf("reconcile load balancer member: %w", err)
		}
	} else if ptr.Deref(openStackCluster.Spec.APIServer.GetEnableFloatingIP(), true) && ptr.Deref(openStackCluster.Spec.EnableExternalNetwork, true) {
		var floatingIPAddress *string
		switch {
		case openStackCluster.Spec.ControlPlaneEndpoint != nil && openStackCluster.Spec.ControlPlaneEndpoint.IsValid():
			floatingIPAddress = &openStackCluster.Spec.ControlPlaneEndpoint.Host
		case openStackCluster.Spec.APIServer.GetFloatingIP() != nil:
			floatingIPAddress = openStackCluster.Spec.APIServer.GetFloatingIP()
		}
		fp, err := networkingService.GetOrCreateFloatingIP(openStackMachine, openStackCluster, clusterResourceName, floatingIPAddress)
		if err != nil {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    infrav1.APIServerIngressReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  infrav1.FloatingIPErrorReason,
				Message: fmt.Sprintf("Floating IP cannot be obtained or created: %v", err),
			})
			return fmt.Errorf("get or create floating IP %v: %w", floatingIPAddress, err)
		}
		port, err := computeService.GetManagementPort(openStackCluster, instanceStatus)
		if err != nil {
			conditions.Set(openStackMachine, metav1.Condition{
				Type:    infrav1.APIServerIngressReadyCondition,
				Status:  metav1.ConditionFalse,
				Reason:  infrav1.FloatingIPErrorReason,
				Message: fmt.Sprintf("Obtaining management port for control plane machine failed: %v", err),
			})
			return fmt.Errorf("get management port for control plane machine: %w", err)
		}

		if fp.PortID != "" {
			scope.Logger().Info("Floating IP already associated to a port", "id", fp.ID, "fixedIP", fp.FixedIP, "portID", port.ID)
		} else {
			err = networkingService.AssociateFloatingIP(openStackMachine, fp, port.ID)
			if err != nil {
				conditions.Set(openStackMachine, metav1.Condition{
					Type:    infrav1.APIServerIngressReadyCondition,
					Status:  metav1.ConditionFalse,
					Reason:  infrav1.FloatingIPErrorReason,
					Message: fmt.Sprintf("Associating floating IP failed: %v", err),
				})
				return fmt.Errorf("associate floating IP %q with port %q: %w", fp.FloatingIP, port.ID, err)
			}
		}
	}
	conditions.Set(openStackMachine, metav1.Condition{
		Type:   infrav1.APIServerIngressReadyCondition,
		Status: metav1.ConditionTrue,
		Reason: infrav1.ReadyConditionReason,
	})
	return nil
}

// getManagedSecurityGroup returns the ID of the security group managed by the
// OpenStackCluster whether it's a control plane or a worker machine.
func getManagedSecurityGroup(openStackCluster *infrav1.OpenStackCluster, machine *clusterv1.Machine) *string {
	if openStackCluster.Spec.ManagedSecurityGroups == nil {
		return nil
	}

	if machine == nil {
		return nil
	}

	if util.IsControlPlaneMachine(machine) {
		if openStackCluster.Status.ControlPlaneSecurityGroup != nil {
			return &openStackCluster.Status.ControlPlaneSecurityGroup.ID
		}
	} else {
		if openStackCluster.Status.WorkerSecurityGroup != nil {
			return &openStackCluster.Status.WorkerSecurityGroup.ID
		}
	}

	return nil
}

func (r *OpenStackMachineReconciler) reconcileLoadBalancerMember(scope *scope.WithLogger, openStackCluster *infrav1.OpenStackCluster, openStackMachine *infrav1.OpenStackMachine, instanceNS *compute.InstanceNetworkStatus, clusterResourceName string) error {
	ip := instanceNS.IP(openStackCluster.Status.Network.Name)
	loadbalancerService, err := loadbalancer.NewService(scope)
	if err != nil {
		return err
	}

	return loadbalancerService.ReconcileLoadBalancerMember(openStackCluster, openStackMachine, clusterResourceName, ip)
}

// OpenStackClusterToOpenStackMachines is a handler.ToRequestsFunc to be used to enqeue requests for reconciliation
// of OpenStackMachines.
func (r *OpenStackMachineReconciler) OpenStackClusterToOpenStackMachines(_ context.Context) handler.MapFunc {
	return func(ctx context.Context, o client.Object) []ctrl.Request {
		c, ok := o.(*infrav1.OpenStackCluster)
		if !ok {
			panic(fmt.Sprintf("Expected a OpenStackCluster but got a %T", o))
		}

		return r.requestsForSelectedOpenStackCluster(ctx, c)
	}
}

func (r *OpenStackMachineReconciler) requeueOpenStackMachinesForUnpausedCluster(ctx context.Context) handler.MapFunc {
	log := ctrl.LoggerFrom(ctx)
	return func(ctx context.Context, o client.Object) []ctrl.Request {
		c, ok := o.(*clusterv1.Cluster)
		if !ok {
			panic(fmt.Sprintf("Expected a Cluster but got a %T", o))
		}

		log := log.WithValues("objectMapper", "clusterToOpenStackMachine", "namespace", c.Namespace, "cluster", c.Name)

		return r.requestsForCluster(ctx, log, c.Namespace, c.Name)
	}
}

func (r *OpenStackMachineReconciler) requestsForCluster(ctx context.Context, log logr.Logger, namespace, name string) []ctrl.Request {
	labels := map[string]string{clusterv1.ClusterNameLabel: name}
	machineList := &clusterv1.MachineList{}
	if err := r.Client.List(ctx, machineList, client.InNamespace(namespace), client.MatchingLabels(labels)); err != nil {
		log.Error(err, "Failed to get owned Machines, skipping mapping.")
		return nil
	}

	result := make([]ctrl.Request, 0, len(machineList.Items))
	for _, m := range machineList.Items {
		if m.Spec.InfrastructureRef.Name != "" && r.regionalMachineRequestForCluster(ctx, &m, name) {
			result = append(result, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: m.Namespace, Name: m.Spec.InfrastructureRef.Name}})
		}
	}
	return result
}
