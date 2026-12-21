/*
Copyright 2026 The Kubernetes Authors.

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
	"reflect"
	"sort"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/annotations"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	utils "sigs.k8s.io/cluster-api-provider-openstack/pkg/utils/controllers"
)

const (
	regionalContextNotSupportedReason = "UnsupportedRegionalContext"
	openStackMachineKind              = "OpenStackMachine"
	capiClusterKind                   = "Cluster"
)

var errUnsafeRegionalContext = errors.New("regional infrastructure context is unsafe")

// A Kubernetes reader error may contain untrusted server details. Keep the cause
// available for errors.Is/As without copying those details into status or logs.
type regionalReadError struct {
	message string
	cause   error
}

func (e *regionalReadError) Error() string { return e.message }
func (e *regionalReadError) Unwrap() error { return e.cause }

func (r *OpenStackClusterReconciler) clusterAPIReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func ownerReferenceMatches(ref metav1.OwnerReference, kind, name string, owner client.Object) bool {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	return err == nil && gv.Group == clusterv1.GroupVersion.Group && gv.Version != "" && ref.Kind == kind && ref.Name == name &&
		owner.GetUID() != "" && ref.UID == owner.GetUID()
}

func nativeContextOwnedBy(context *infrav1.OpenStackCluster, cluster *clusterv1.Cluster) bool {
	if context.Namespace != cluster.Namespace {
		return false
	}
	for _, ref := range context.OwnerReferences {
		if ownerReferenceMatches(ref, capiClusterKind, cluster.Name, cluster) {
			return true
		}
	}
	return false
}

func nativeMachineOwnedBy(native *infrav1.OpenStackMachine, machine *clusterv1.Machine) bool {
	for _, ref := range native.OwnerReferences {
		if ownerReferenceMatches(ref, "Machine", machine.Name, machine) {
			return true
		}
	}
	return false
}

// hasRegionalMachineConsumers is conservative for pre-feature machines. Their
// explicit ports/identity can use a regional network even though they have no
// selected-cluster field. Preserve that legacy broad deletion barrier until all
// participating native machine templates have explicit references.
func (r *OpenStackClusterReconciler) hasRegionalMachineConsumers(ctx context.Context, cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster) (bool, error) {
	reader := r.clusterAPIReader()
	continuation := ""
	for {
		list := &clusterv1.MachineList{}
		if err := reader.List(ctx, list, client.InNamespace(cluster.Namespace), client.Limit(100), client.Continue(continuation)); err != nil {
			return false, &regionalReadError{message: "Cannot read machine consumers; native infrastructure is retained.", cause: err}
		}
		for i := range list.Items {
			machine := &list.Items[i]
			if machine.Spec.ClusterName != cluster.Name && machine.Labels[clusterv1.ClusterNameLabel] != cluster.Name {
				continue
			}
			ref := machine.Spec.InfrastructureRef
			if ref.APIGroup == "" || ref.Kind == "" || ref.Name == "" {
				return true, nil
			}
			// Preserve the native provider-kind filter before classifying this
			// CAPO consumer's selected regional context.
			if !hasOpenStackInfrastructure(machine) {
				continue
			}
			if machine.Spec.ClusterName != cluster.Name || machine.Labels[clusterv1.ClusterNameLabel] != cluster.Name {
				return true, nil
			}
			native := &infrav1.OpenStackMachine{}
			if err := reader.Get(ctx, client.ObjectKey{Namespace: machine.Namespace, Name: ref.Name}, native); err != nil {
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				return false, &regionalReadError{message: "Cannot classify native machine consumers; infrastructure is retained.", cause: err}
			}
			if !nativeMachineOwnedBy(native, machine) || native.Spec.OpenStackClusterRef == nil {
				return true, nil
			}
			name, err := utils.OpenStackClusterNameForRef(cluster, native.Spec.OpenStackClusterRef)
			if err != nil {
				return false, &regionalReadError{message: "A native machine has an invalid regional reference; infrastructure is retained.", cause: err}
			}
			if name == target.Name {
				return true, nil
			}
		}
		if list.Continue == "" {
			return r.hasResidualRegionalMachineConsumers(ctx, cluster, target)
		}
		continuation = list.Continue
	}
}

// validateRegionalClusterContext checks metadata/configuration hazards before
// cloud writes. It does not prove different credential references select distinct
// physical service endpoints; that remains a tested deployment prerequisite.
func validateRegionalClusterContext(ctx context.Context, reader client.Reader, cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster) error {
	contexts := &infrav1.OpenStackClusterList{}
	if err := reader.List(ctx, contexts, client.InNamespace(cluster.Namespace)); err != nil {
		return &regionalReadError{message: "Cannot inspect native infrastructure contexts; cloud changes are blocked.", cause: err}
	}
	owned := make([]*infrav1.OpenStackCluster, 0, len(contexts.Items))
	var listedTarget *infrav1.OpenStackCluster
	for i := range contexts.Items {
		observed := &contexts.Items[i]
		if observed.Name == target.Name {
			listedTarget = observed
		}
		if nativeContextOwnedBy(observed, cluster) {
			owned = append(owned, observed)
		}
	}
	canonical := cluster.Spec.InfrastructureRef.Name
	noncanonical := canonical != "" && target.Name != canonical
	unknownCanonical := canonical == "" && nativeContextOwnedBy(target, cluster)
	if len(owned) < 2 && !noncanonical && !unknownCanonical {
		return nil
	}
	if canonical == "" || !nativeContextOwnedBy(target, cluster) {
		return fmt.Errorf("%w: current CAPI owner UID and canonical infrastructure identity are required", errUnsafeRegionalContext)
	}
	if listedTarget == nil || !nativeContextOwnedBy(listedTarget, cluster) || !regionalTargetSnapshotMatches(target, listedTarget) {
		return fmt.Errorf("%w: selected infrastructure changed; retry against its current ownership and resource version", errUnsafeRegionalContext)
	}
	if err := validateRegionalPeerConfiguration(owned); err != nil {
		return err
	}
	if err := validateNoSharedRegionalBastion(ctx, reader, cluster); err != nil {
		return err
	}
	if noncanonical {
		return validateRegionalWorkerIngress(cluster, target)
	}
	return nil
}

func regionalTargetSnapshotMatches(expected, observed *infrav1.OpenStackCluster) bool {
	if expected.UID != observed.UID || (expected.ResourceVersion != "" && expected.ResourceVersion != observed.ResourceVersion) {
		return false
	}
	return reflect.DeepEqual(expected.Spec, observed.Spec) && reflect.DeepEqual(expected.OwnerReferences, observed.OwnerReferences) &&
		reflect.DeepEqual(expected.Labels, observed.Labels) && reflect.DeepEqual(expected.Annotations, observed.Annotations) &&
		reflect.DeepEqual(expected.DeletionTimestamp, observed.DeletionTimestamp)
}

func validateRegionalPeerConfiguration(owned []*infrav1.OpenStackCluster) error {
	for _, nativeContext := range owned {
		if nativeContext.Spec.Bastion.IsEnabled() {
			return fmt.Errorf("%w: bastions must be disabled on every native context sharing a CAPI Cluster", errUnsafeRegionalContext)
		}
	}
	for i := range owned {
		for j := i + 1; j < len(owned); j++ {
			if sameRegionalIdentityReference(owned[i].Spec.IdentityRef, owned[j].Spec.IdentityRef) {
				return fmt.Errorf("%w: native contexts cannot share an identical cloud identity reference", errUnsafeRegionalContext)
			}
		}
	}
	return nil
}

func validateNoSharedRegionalBastion(ctx context.Context, reader client.Reader, cluster *clusterv1.Cluster) error {
	bastion := &infrav1alpha1.OpenStackServer{}
	err := reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: bastionName(cluster.Name)}, bastion)
	if err == nil {
		return fmt.Errorf("%w: an existing shared bastion requires verified cleanup before regional contexts can reconcile", errUnsafeRegionalContext)
	}
	if !apierrors.IsNotFound(err) {
		return &regionalReadError{message: "Cannot inspect the shared bastion; cloud changes are blocked.", cause: err}
	}
	return nil
}

func validateRegionalWorkerIngress(cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster) error {
	if target.Spec.APIServer.GetManagedLoadBalancer().IsEnabled() || ptr.Deref(target.Spec.APIServer.GetEnableFloatingIP(), true) {
		return fmt.Errorf("%w: noncanonical worker contexts must disable managed API load balancers and API floating IPs", errUnsafeRegionalContext)
	}
	if target.Spec.ControlPlaneEndpoint == nil || !target.Spec.ControlPlaneEndpoint.IsValid() {
		return fmt.Errorf("%w: noncanonical worker contexts require the shared control plane endpoint", errUnsafeRegionalContext)
	}
	endpoint := cluster.Spec.ControlPlaneEndpoint
	if endpoint.Host != "" && endpoint.Port != 0 && *target.Spec.ControlPlaneEndpoint != endpoint {
		return fmt.Errorf("%w: noncanonical worker contexts must use the owning Cluster control plane endpoint", errUnsafeRegionalContext)
	}
	return nil
}

func sameRegionalIdentityReference(a, b infrav1.OpenStackIdentityReference) bool {
	if a.Type == "" {
		a.Type = "Secret"
	}
	if b.Type == "" {
		b.Type = "Secret"
	}
	return a == b
}

// ClusterToOwnedOpenStackClusters is a wake-up hint, not adoption authority.
// Ownership-sensitive decisions use the uncached reader during reconciliation.
func (r *OpenStackClusterReconciler) ClusterToOwnedOpenStackClusters(ctx context.Context, object client.Object) []reconcile.Request {
	cluster, ok := object.(*clusterv1.Cluster)
	if !ok {
		return nil
	}
	contexts := &infrav1.OpenStackClusterList{}
	if err := r.Client.List(ctx, contexts, client.InNamespace(cluster.Namespace)); err != nil {
		return nil
	}
	selected := make(map[string]bool, len(contexts.Items))
	for i := range contexts.Items {
		context := &contexts.Items[i]
		if !nativeContextOwnedBy(context, cluster) || !r.regionalContextCanBeEnqueued(context) {
			continue
		}
		selected[context.Name] = true
	}
	ref := cluster.Spec.InfrastructureRef
	if ref.APIGroup == infrav1.SchemeGroupVersion.Group && ref.Kind == "OpenStackCluster" && ref.Name != "" && !selected[ref.Name] {
		canonical := &infrav1.OpenStackCluster{}
		if err := r.Client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: ref.Name}, canonical); err == nil && r.regionalContextCanBeEnqueued(canonical) {
			selected[canonical.Name] = true
		}
	}
	names := make([]string, 0, len(selected))
	for name := range selected {
		names = append(names, name)
	}
	sort.Strings(names)
	requests := make([]reconcile.Request, 0, len(names))
	for _, name := range names {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: cluster.Namespace, Name: name}})
	}
	return requests
}

func (r *OpenStackClusterReconciler) regionalContextCanBeEnqueued(context *infrav1.OpenStackCluster) bool {
	// Paused contexts still need wake-up events to report their Paused condition.
	return !annotations.IsExternallyManaged(context) &&
		(r.WatchFilterValue == "" || context.Labels[clusterv1.WatchLabel] == r.WatchFilterValue)
}
