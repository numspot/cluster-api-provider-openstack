/*
Copyright 2025 The Kubernetes Authors.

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
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	conditions "sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/predicates"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/cloud/services/compute"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/cloud/services/networking"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
	controllers "sigs.k8s.io/cluster-api-provider-openstack/pkg/utils/controllers"
)

const (
	imagePropertyForOS = "os_type"

	// annotationAllowedAddressPairs tracks the last-applied allowedAddressPairs per
	// OpenStackMachine (stored as JSON). Written as a metadata annotation so we never
	// touch the immutable OSM spec, which would trigger the spec-immutability webhook.
	annotationAllowedAddressPairs = "infrastructure.cluster.x-k8s.io/osmt-allowed-address-pairs"
)

// Set here so we can easily mock it in tests.
var (
	newComputeService    = compute.NewService
	newNetworkingService = networking.NewService
)

// OpenStackMachineTemplateReconciler reconciles a OpenStackMachineTemplate object.
// it only updates the .status field to allow auto-scaling.
type OpenStackMachineTemplateReconciler struct {
	Client           client.Client
	APIReader        client.Reader
	Recorder         events.EventRecorder
	WatchFilterValue string
	ScopeFactory     scope.Factory
	CaCertificates   []byte // PEM encoded ca certificates.
}

// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackmachinetemplates,verbs=get;list;watch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackmachinetemplates/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackmachines,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=openstackservers,verbs=get;list;watch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machinesets,verbs=get;list;watch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines,verbs=get;list;watch

func (r *OpenStackMachineTemplateReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, reterr error) {
	log := ctrl.LoggerFrom(ctx)

	// Fetch the OpenStackMachine instance.
	openStackMachineTemplate := &infrav1.OpenStackMachineTemplate{}
	// Keep the source UID, selection and pause/filter metadata current too.
	err := r.machineTemplateAPIReader().Get(ctx, req.NamespacedName, openStackMachineTemplate)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	log = log.WithValues("OpenStackMachineTemplate", klog.KObj(openStackMachineTemplate))
	log.V(4).Info("Reconciling OpenStackMachineTemplate")

	// If OSMT is set for deletion, do nothing
	if !openStackMachineTemplate.DeletionTimestamp.IsZero() {
		log.Info("OpenStackMachineTemplate marked for deletion, skipping reconciliation")
		return ctrl.Result{}, nil
	}

	if !regionalMachineObjectAllowed(openStackMachineTemplate, r.WatchFilterValue) {
		return ctrl.Result{}, nil
	}
	patchHelper, err := patch.NewHelper(openStackMachineTemplate, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	controllers.EnsureConditionReasons(openStackMachineTemplate)
	defer func() {
		if err := patchHelper.Patch(ctx, openStackMachineTemplate); err != nil {
			result = ctrl.Result{}
			reterr = kerrors.NewAggregate([]error{reterr, err})
		}
	}()

	// ClusterClass source templates are skipped until instantiated for a Cluster.
	var cluster *clusterv1.Cluster
	if openStackMachineTemplate.Spec.Template.Spec.OpenStackClusterRef != nil {
		cluster, err = regionalTemplateOwner(ctx, r.machineTemplateAPIReader(), openStackMachineTemplate)
		if err != nil {
			setRegionalMachineContextFailure(openStackMachineTemplate, err, false)
			return ctrl.Result{}, err
		}
	} else {
		cluster, err = util.GetOwnerCluster(ctx, r.Client, openStackMachineTemplate.ObjectMeta)
	}
	if err != nil || cluster == nil {
		log.Info("OpenStackMachineTemplate is missing owner Cluster or Cluster does not exist")
		return ctrl.Result{}, nil
	}

	log = log.WithValues("Cluster", klog.KObj(cluster))

	if annotations.IsPaused(cluster, openStackMachineTemplate) {
		log.Info("OpenStackMachineTemplate or linked Cluster is marked as paused. Won't reconcile")
		return ctrl.Result{}, nil
	}

	reader := client.Reader(r.Client)
	if openStackMachineTemplate.Spec.Template.Spec.OpenStackClusterRef != nil {
		reader = r.machineTemplateAPIReader()
	}
	infraCluster, err := selectRegionalMachineContext(ctx, reader, cluster, &openStackMachineTemplate.Spec.Template.Spec, nil, false, r.WatchFilterValue)
	if err != nil {
		setRegionalMachineContextFailure(openStackMachineTemplate, err, false)
		return ctrl.Result{}, err
	}

	log = log.WithValues("OpenStackCluster", klog.KObj(infraCluster))

	clientScope, err := r.ScopeFactory.NewClientScopeFromObject(ctx, r.Client, r.CaCertificates, log, openStackMachineTemplate, infraCluster)
	if err != nil {
		conditions.Set(openStackMachineTemplate, metav1.Condition{
			Type:    infrav1.OpenStackAuthenticationSucceeded,
			Status:  metav1.ConditionFalse,
			Reason:  infrav1.OpenStackAuthenticationFailedReason,
			Message: "Failed to create OpenStack client scope; verify the selected identity and credential access.",
		})
		if openStackMachineTemplate.Spec.Template.Spec.OpenStackClusterRef != nil {
			return ctrl.Result{}, &regionalReadError{message: "Failed to create the selected OpenStack client scope.", cause: err}
		}
		return ctrl.Result{}, err
	}
	conditions.Set(openStackMachineTemplate, metav1.Condition{
		Type:   infrav1.OpenStackAuthenticationSucceeded,
		Status: metav1.ConditionTrue,
		Reason: infrav1.ReadyConditionReason,
	})
	scope := scope.NewWithLogger(clientScope, log)

	// Handle non-deleted OpenStackMachineTemplates
	if err := r.reconcileNormal(ctx, scope, cluster.Name, openStackMachineTemplate); err != nil {
		if openStackMachineTemplate.Spec.Template.Spec.OpenStackClusterRef != nil {
			err = &regionalReadError{message: "Cannot reconcile the selected template context; verify cloud access and matching native machine/server identities.", cause: err}
			setRegionalMachineContextFailure(openStackMachineTemplate, err, false)
		}
		return ctrl.Result{}, err
	}
	conditions.Set(openStackMachineTemplate, metav1.Condition{Type: clusterv1.ReadyCondition, Status: metav1.ConditionTrue, Reason: infrav1.ReadyConditionReason})
	log.V(4).Info("Successfully reconciled OpenStackMachineTemplate")
	return ctrl.Result{}, nil
}

func (r *OpenStackMachineTemplateReconciler) reconcileNormal(ctx context.Context, scope *scope.WithLogger, clusterName string, openStackMachineTemplate *infrav1.OpenStackMachineTemplate) (reterr error) {
	log := scope.Logger()

	computeService, err := newComputeService(scope)
	if err != nil {
		return err
	}

	flavorID, err := computeService.GetFlavorID(openStackMachineTemplate.Spec.Template.Spec.Flavor)
	if err != nil {
		return err
	}

	flavor, err := computeService.GetFlavor(flavorID)
	if err != nil {
		return err
	}

	log.V(4).Info("Retrieved flavor details", "flavorID", flavorID)

	if openStackMachineTemplate.Status.Capacity == nil {
		log.V(4).Info("Initializing status capacity map")
		openStackMachineTemplate.Status.Capacity = corev1.ResourceList{}
	}

	if flavor.VCPUs > 0 {
		openStackMachineTemplate.Status.Capacity[corev1.ResourceCPU] = *resource.NewQuantity(int64(flavor.VCPUs), resource.DecimalSI)
	}

	if flavor.RAM > 0 {
		// flavor.RAM is in MiB -> convert to bytes
		ramBytes := int64(flavor.RAM) * 1024 * 1024
		openStackMachineTemplate.Status.Capacity[corev1.ResourceMemory] = *resource.NewQuantity(ramBytes, resource.BinarySI)
	}

	if flavor.Ephemeral > 0 {
		// flavor.Ephemeral is in GiB -> convert to bytes
		ephemeralBytes := int64(flavor.Ephemeral) * 1024 * 1024 * 1024
		openStackMachineTemplate.Status.Capacity[corev1.ResourceEphemeralStorage] = *resource.NewQuantity(ephemeralBytes, resource.BinarySI)
	}

	// storage depends on whether user boots-from-volume or not
	if openStackMachineTemplate.Spec.Template.Spec.RootVolume != nil && openStackMachineTemplate.Spec.Template.Spec.RootVolume.SizeGiB > 0 {
		// RootVolume.SizeGib is in GiB -> convert to bytes
		storageBytes := int64(openStackMachineTemplate.Spec.Template.Spec.RootVolume.SizeGiB) * 1024 * 1024 * 1024
		openStackMachineTemplate.Status.Capacity[corev1.ResourceStorage] = *resource.NewQuantity(storageBytes, resource.BinarySI)
	} else if flavor.Disk > 0 {
		// flavor.Disk is in GiB -> convert to bytes
		storageBytes := int64(flavor.Disk) * 1024 * 1024 * 1024
		openStackMachineTemplate.Status.Capacity[corev1.ResourceStorage] = *resource.NewQuantity(storageBytes, resource.BinarySI)
	}

	// reconcileAllowedAddressPairs is called independently of the image/flavor logic so that
	// it is never skipped by an early return (e.g. when imageID is not yet resolvable).
	if err := r.reconcileAllowedAddressPairs(ctx, scope, clusterName, openStackMachineTemplate); err != nil {
		return err
	}

	imageID, err := computeService.GetImageID(ctx, r.Client, openStackMachineTemplate.Namespace, openStackMachineTemplate.Spec.Template.Spec.Image)
	if err != nil {
		return err
	}
	if imageID == nil {
		return nil
	}

	image, err := computeService.GetImageDetails(*imageID)
	if err != nil {
		return err
	}

	log.V(4).Info("Retrieved image details", "imageID", imageID)

	if image.Properties != nil {
		if v, ok := image.Properties[imagePropertyForOS]; ok {
			if osType, ok := v.(string); ok {
				openStackMachineTemplate.Status.NodeInfo.OperatingSystem = osType
			}
		}
	}

	return nil
}

// reconcileAllowedAddressPairs updates the allowedAddressPairs on existing Neutron ports
// to match what is defined in the OpenStackMachineTemplate.
// Idempotency is tracked via an annotation on each OpenStackMachine so that only a
// metadata-only patch is needed — this avoids touching the immutable OSM spec.
func (r *OpenStackMachineTemplateReconciler) reconcileAllowedAddressPairs(ctx context.Context, scope *scope.WithLogger, clusterName string, openStackMachineTemplate *infrav1.OpenStackMachineTemplate) error {
	if len(openStackMachineTemplate.Spec.Template.Spec.Ports) == 0 || clusterName == "" {
		return nil
	}

	// Build the desired state as JSON for idempotency comparison.
	type portPairs = []infrav1.AddressPair
	templatePorts := openStackMachineTemplate.Spec.Template.Spec.Ports
	desired := make([]portPairs, len(templatePorts))
	for i, p := range templatePorts {
		desired[i] = p.AllowedAddressPairs
	}
	desiredJSON, err := json.Marshal(desired)
	if err != nil {
		return err
	}
	state := &allowedAddressPairsReconciler{
		reconciler: r, scope: scope, reader: r.Client,
		template: openStackMachineTemplate, desired: string(desiredJSON),
	}
	if openStackMachineTemplate.Spec.Template.Spec.OpenStackClusterRef != nil {
		state.reader = r.machineTemplateAPIReader()
		state.selectedCluster, state.selectedContext, err = r.regionalAAPContext(ctx, openStackMachineTemplate)
		if err != nil {
			return err
		}
	}

	// List MachineSets and Machines in the namespace for this cluster.
	machineSetList := &clusterv1.MachineSetList{}
	if err := state.reader.List(ctx, machineSetList,
		client.InNamespace(openStackMachineTemplate.Namespace),
		client.MatchingLabels{clusterv1.ClusterNameLabel: clusterName},
	); err != nil {
		return err
	}
	machineList := &clusterv1.MachineList{}
	if err := state.reader.List(ctx, machineList,
		client.InNamespace(openStackMachineTemplate.Namespace),
		client.MatchingLabels{clusterv1.ClusterNameLabel: clusterName},
	); err != nil {
		return err
	}
	for i := range machineSetList.Items {
		ms := &machineSetList.Items[i]
		if ms.Spec.Template.Spec.InfrastructureRef.Name != openStackMachineTemplate.Name {
			continue
		}
		for j := range machineList.Items {
			machine := &machineList.Items[j]
			if !isOwnedByMachineSet(machine, ms) {
				continue
			}
			if err := state.reconcileMachine(ctx, ms, machine); err != nil {
				return err
			}
		}
	}
	return nil
}

// allowedAddressPairsReconciler retains per-pass authorization and the lazily
// initialized networking service while each Machine is reconciled independently.
type allowedAddressPairsReconciler struct {
	reconciler        *OpenStackMachineTemplateReconciler
	scope             *scope.WithLogger
	reader            client.Reader
	template          *infrav1.OpenStackMachineTemplate
	desired           string
	selectedCluster   *clusterv1.Cluster
	selectedContext   *infrav1.OpenStackCluster
	networkingService *networking.Service
}

func (s *allowedAddressPairsReconciler) reconcileMachine(ctx context.Context, ms *clusterv1.MachineSet, machine *clusterv1.Machine) error {
	infraName := machine.Spec.InfrastructureRef.Name
	if infraName == "" {
		return nil
	}
	osm := &infrav1.OpenStackMachine{}
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: s.template.Namespace, Name: infraName}, osm); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !regionalMachineObjectAllowed(osm, s.reconciler.WatchFilterValue) || !osm.DeletionTimestamp.IsZero() {
		return nil
	}
	if s.selectedContext == nil && osm.Spec.OpenStackClusterRef != nil {
		// A legacy template's canonical scope cannot update an explicitly
		// selected child's ports in another native context.
		return nil
	}
	if s.selectedContext != nil {
		if err := validateRegionalAAPMachine(s.selectedCluster, s.selectedContext, s.template, ms, machine, osm); err != nil {
			return err
		}
	}
	if osm.Annotations[annotationAllowedAddressPairs] == s.desired {
		return nil
	}
	server, err := s.serverForMachine(ctx, osm)
	if err != nil || server == nil {
		return err
	}
	if err := s.updatePorts(osm, server); err != nil {
		return err
	}

	// Record the applied state in an annotation (metadata-only patch).
	osmCopy := osm.DeepCopy()
	if osm.Annotations == nil {
		osm.Annotations = map[string]string{}
	}
	osm.Annotations[annotationAllowedAddressPairs] = s.desired
	return s.reconciler.Client.Patch(ctx, osm, client.MergeFrom(osmCopy))
}

func (s *allowedAddressPairsReconciler) serverForMachine(ctx context.Context, osm *infrav1.OpenStackMachine) (*infrav1alpha1.OpenStackServer, error) {
	// Port IDs are stored in the OpenStackServer status (same name as the OSM).
	server := &infrav1alpha1.OpenStackServer{}
	if err := s.reader.Get(ctx, client.ObjectKeyFromObject(osm), server); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if s.selectedContext != nil {
		if err := validateRegionalMachineServer(server, osm, s.selectedContext); err != nil {
			return nil, err
		}
	}
	if !server.DeletionTimestamp.IsZero() || server.Status.Resources == nil || len(server.Status.Resources.Ports) == 0 {
		return nil, nil
	}
	return server, nil
}

func (s *allowedAddressPairsReconciler) updatePorts(osm *infrav1.OpenStackMachine, server *infrav1alpha1.OpenStackServer) error {
	if s.networkingService == nil {
		var err error
		s.networkingService, err = newNetworkingService(s.scope)
		if err != nil {
			return err
		}
	}
	// Previously-applied pairs per port; a missing/invalid annotation means none.
	type portPairs = []infrav1.AddressPair
	var applied []portPairs
	_ = json.Unmarshal([]byte(osm.Annotations[annotationAllowedAddressPairs]), &applied)
	templatePorts := s.template.Spec.Template.Spec.Ports
	log := s.scope.Logger()
	for portIdx, portStatus := range server.Status.Resources.Ports {
		if portIdx >= len(templatePorts) {
			break
		}
		pairs := templatePorts[portIdx].AllowedAddressPairs
		// Skip no-op updates: even an empty PUT is policy-checked by Neutron
		// and returns 403 on networks the project doesn't own.
		var prev portPairs
		if portIdx < len(applied) {
			prev = applied[portIdx]
		}
		if len(prev) == 0 && len(pairs) == 0 {
			continue
		}
		log.Info("Updating spec.template.spec.ports[*].allowedAddressPairs on Neutron port",
			openStackMachineKind, klog.KObj(osm), "portID", portStatus.ID, "portIndex", portIdx)
		if err := s.networkingService.UpdateAllowedAddressPairs(portStatus.ID, pairs); err != nil {
			if s.selectedContext != nil {
				return &regionalReadError{message: "Cannot update allowed address pairs in the selected native context.", cause: err}
			}
			log.Error(err, "Failed to update spec.template.spec.ports[*].allowedAddressPairs",
				openStackMachineKind, klog.KObj(osm), "portID", portStatus.ID)
			return err
		}
	}
	return nil
}

// isOwnedByMachineSet returns true if the Machine has an owner reference pointing to ms.
func isOwnedByMachineSet(machine *clusterv1.Machine, ms *clusterv1.MachineSet) bool {
	for _, ref := range machine.OwnerReferences {
		if ref.Kind == "MachineSet" && ref.Name == ms.Name {
			return true
		}
	}
	return false
}

func (r *OpenStackMachineTemplateReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager, options controller.Options) error {
	log := ctrl.LoggerFrom(ctx)
	r.APIReader = mgr.GetAPIReader()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &infrav1.OpenStackMachineTemplate{}, regionalTemplateContextIndex, regionalTemplateContextKeys); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &infrav1.OpenStackMachineTemplate{}, regionalTemplateOwnerIndex, regionalTemplateOwnerKeys); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(options).
		For(&infrav1.OpenStackMachineTemplate{}).
		WithEventFilter(predicates.ResourceNotPausedAndHasFilterLabel(mgr.GetScheme(), log, r.WatchFilterValue)).
		WithEventFilter(predicates.ResourceIsNotExternallyManaged(mgr.GetScheme(), log)).
		Watches(&infrav1.OpenStackCluster{}, handler.EnqueueRequestsFromMapFunc(r.OpenStackClusterToOpenStackMachineTemplates)).
		Watches(&clusterv1.Cluster{}, handler.EnqueueRequestsFromMapFunc(r.ClusterToOpenStackMachineTemplates)).
		Complete(r)
}
