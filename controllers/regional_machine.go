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

/*
Copyright 2026 Numspot.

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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	conditions "sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/paused"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	utils "sigs.k8s.io/cluster-api-provider-openstack/pkg/utils/controllers"
)

const regionalMachineContextNotReadyReason = "OpenStackClusterContextNotReady"

var errRegionalMachineContext = errors.New("selected OpenStackCluster context is unavailable")

func (r *OpenStackMachineReconciler) machineAPIReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *OpenStackMachineTemplateReconciler) machineTemplateAPIReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// Event filters only constrain incoming events. Check selected targets too, so
// a parent event cannot cross a pause, watch or external-management boundary.
func regionalMachineObjectAllowed(object client.Object, watchFilter string) bool {
	return !annotations.HasPaused(object) && !annotations.IsExternallyManaged(object) &&
		(watchFilter == "" || object.GetLabels()[clusterv1.WatchLabel] == watchFilter)
}

func setRegionalMachineContextFailure(object conditions.Setter, err error, machine bool) {
	for _, typ := range []string{clusterv1.ReadyCondition, infrav1.InstanceReadyCondition} {
		if !machine && typ == infrav1.InstanceReadyCondition {
			continue
		}
		conditions.Set(object, metav1.Condition{
			Type: typ, Status: metav1.ConditionFalse,
			Reason: regionalMachineContextNotReadyReason, Message: err.Error(),
		})
	}
}

// patchRegionalMachineContextFailure persists selection failures that occur
// before the reconciler reaches its normal status patch helper.
func patchRegionalMachineContextFailure(ctx context.Context, c client.Client, object paused.ConditionSetter, selectionErr error, machine bool) error {
	patchHelper, err := patch.NewHelper(object, c)
	if err != nil {
		return errors.Join(selectionErr, err)
	}
	utils.EnsureConditionReasons(object)
	setRegionalMachineContextFailure(object, selectionErr, machine)
	owned := []string{clusterv1.ReadyCondition}
	if machine {
		owned = append(owned, infrav1.InstanceReadyCondition)
	}
	return errors.Join(selectionErr, patchHelper.Patch(ctx, object, patch.WithOwnedConditions{Conditions: owned}))
}

// Explicit references are opt-in to stronger membership checks. Legacy nil-ref
// lookup and overrides intentionally retain their original behavior.
func regionalMachineOwners(ctx context.Context, reader client.Reader, native *infrav1.OpenStackMachine) (*clusterv1.Machine, *clusterv1.Cluster, error) {
	for _, ref := range native.OwnerReferences {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil || gv.Group != clusterv1.GroupVersion.Group || ref.Kind != "Machine" {
			continue
		}
		machine := &clusterv1.Machine{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: native.Namespace, Name: ref.Name}, machine); err != nil {
			return nil, nil, &regionalReadError{message: "Cannot read the owning CAPI Machine; selected infrastructure is retained.", cause: err}
		}
		infra := machine.Spec.InfrastructureRef
		if !nativeMachineOwnedBy(native, machine) || infra.APIGroup != infrav1.GroupName || infra.Kind != openStackMachineKind || infra.Name != native.Name ||
			machine.Spec.ClusterName == "" || machine.Labels[clusterv1.ClusterNameLabel] != machine.Spec.ClusterName {
			return nil, nil, fmt.Errorf("%w: native Machine ownership and actual CAPI cluster membership must match", errRegionalMachineContext)
		}
		cluster := &clusterv1.Cluster{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: native.Namespace, Name: machine.Spec.ClusterName}, cluster); err != nil {
			return nil, nil, &regionalReadError{message: "Cannot read the owning CAPI Cluster; selected infrastructure is retained.", cause: err}
		}
		return machine, cluster, nil
	}
	return nil, nil, fmt.Errorf("%w: a matching CAPI Machine owner reference is required", errRegionalMachineContext)
}

func regionalTemplateOwner(ctx context.Context, reader client.Reader, template *infrav1.OpenStackMachineTemplate) (*clusterv1.Cluster, error) {
	for _, ref := range template.OwnerReferences {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil || gv.Group != clusterv1.GroupVersion.Group || ref.Kind != capiClusterKind {
			continue
		}
		cluster := &clusterv1.Cluster{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: template.Namespace, Name: ref.Name}, cluster); err != nil {
			return nil, &regionalReadError{message: "Cannot read the template's owning CAPI Cluster; cloud changes are blocked.", cause: err}
		}
		if !ownerReferenceMatches(ref, "Cluster", cluster.Name, cluster) {
			return nil, fmt.Errorf("%w: template CAPI Cluster owner UID must match", errRegionalMachineContext)
		}
		return cluster, nil
	}
	// ClusterClass source templates are not yet instantiated for a Cluster.
	return nil, nil
}

func selectRegionalMachineContext(ctx context.Context, reader client.Reader, cluster *clusterv1.Cluster, spec *infrav1.OpenStackMachineSpec, machine *clusterv1.Machine, deleting bool, watchFilter string) (*infrav1.OpenStackCluster, error) {
	target, err := utils.GetInfraClusterWithRef(ctx, reader, cluster, spec.OpenStackClusterRef)
	if err != nil {
		return nil, &regionalReadError{message: regionalSelectionMessage(cluster, spec.OpenStackClusterRef), cause: err}
	}
	if !regionalMachineObjectAllowed(target, watchFilter) {
		return nil, fmt.Errorf("%w: selected OpenStackCluster %q is paused, externally managed or outside this controller's watch filter", errRegionalMachineContext, target.Name)
	}
	if !deleting && !target.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("%w: selected OpenStackCluster %q is deleting; new cloud changes are blocked", errRegionalMachineContext, target.Name)
	}
	if spec.OpenStackClusterRef == nil {
		return target, nil
	}
	if machine != nil && util.IsControlPlaneMachine(machine) && target.Name != cluster.Spec.InfrastructureRef.Name {
		return nil, fmt.Errorf("%w: noncanonical OpenStackCluster %q supports worker Machines only", errRegionalMachineContext, target.Name)
	}
	if spec.IdentityRef != nil && !sameRegionalIdentityReference(*spec.IdentityRef, target.Spec.IdentityRef) {
		return nil, fmt.Errorf("%w: explicit machine identityRef must match selected OpenStackCluster %q; inherit it or use an identical whole reference", errRegionalMachineContext, target.Name)
	}
	// Teardown must remain possible against a retained deleting parent. Unsafe
	// provisioning settings cannot authorize retargeting or block verified cleanup.
	if !deleting {
		if err := validateRegionalClusterContext(ctx, reader, cluster, target); err != nil {
			return nil, err
		}
	}
	return target, nil
}

func regionalSelectionMessage(cluster *clusterv1.Cluster, ref *infrav1.OpenStackClusterReference) string {
	name, err := utils.OpenStackClusterNameForRef(cluster, ref)
	if err != nil {
		return "Cannot select OpenStackCluster: openStackClusterRef.name must be a valid non-empty Kubernetes object name."
	}
	return fmt.Sprintf("Cannot use selected OpenStackCluster %q: verify that it exists and its CAPI Cluster owner group, kind, name and UID match; no canonical fallback is used.", name)
}

func regionalServerOwnedBy(server *infrav1alpha1.OpenStackServer, native *infrav1.OpenStackMachine) bool {
	for _, ref := range server.OwnerReferences {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err == nil && gv.Group == infrav1.GroupName && ref.Kind == openStackMachineKind && ref.Name == native.Name && native.UID != "" && ref.UID == native.UID {
			return true
		}
	}
	return false
}

func validateRegionalMachineServer(server *infrav1alpha1.OpenStackServer, native *infrav1.OpenStackMachine, target *infrav1.OpenStackCluster) error {
	if !regionalServerOwnedBy(server, native) {
		return fmt.Errorf("%w: native server ownership must match the OpenStackMachine UID; no adoption is allowed", errRegionalMachineContext)
	}
	identity := target.Spec.IdentityRef
	if native.Spec.IdentityRef != nil {
		identity = *native.Spec.IdentityRef
	}
	if !sameRegionalIdentityReference(server.Spec.IdentityRef, identity) {
		return fmt.Errorf("%w: native server identity snapshot differs from the selected context; restore the original context before reconciliation or cleanup", errRegionalMachineContext)
	}
	return nil
}

func (r *OpenStackMachineTemplateReconciler) regionalAAPContext(ctx context.Context, template *infrav1.OpenStackMachineTemplate) (*clusterv1.Cluster, *infrav1.OpenStackCluster, error) {
	cluster, err := regionalTemplateOwner(ctx, r.machineTemplateAPIReader(), template)
	if err != nil {
		return nil, nil, err
	}
	if cluster == nil || annotations.IsPaused(cluster, template) {
		return nil, nil, fmt.Errorf("%w: a live unpaused owning CAPI Cluster is required for port updates", errRegionalMachineContext)
	}
	target, err := selectRegionalMachineContext(ctx, r.machineTemplateAPIReader(), cluster, &template.Spec.Template.Spec, nil, false, r.WatchFilterValue)
	return cluster, target, err
}

func validateRegionalAAPMachine(cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster, template *infrav1.OpenStackMachineTemplate, ms *clusterv1.MachineSet, machine *clusterv1.Machine, native *infrav1.OpenStackMachine) error {
	if util.IsControlPlaneMachine(machine) && target.Name != cluster.Spec.InfrastructureRef.Name {
		return fmt.Errorf("%w: noncanonical template contexts support worker Machines only", errRegionalMachineContext)
	}
	ref := ms.Spec.Template.Spec.InfrastructureRef
	infra := machine.Spec.InfrastructureRef
	if ref.APIGroup != infrav1.GroupName || ref.Kind != "OpenStackMachineTemplate" || ref.Name != template.Name || ms.Spec.ClusterName != cluster.Name ||
		machine.Spec.ClusterName != cluster.Name || machine.Labels[clusterv1.ClusterNameLabel] != cluster.Name ||
		infra.APIGroup != infrav1.GroupName || infra.Kind != openStackMachineKind || infra.Name != native.Name || !nativeMachineOwnedBy(native, machine) {
		return fmt.Errorf("%w: AAP updates require matching template, MachineSet and native Machine membership", errRegionalMachineContext)
	}
	owned := false
	for _, owner := range machine.OwnerReferences {
		if ownerReferenceMatches(owner, "MachineSet", ms.Name, ms) {
			owned = true
		}
	}
	if !owned || native.Spec.OpenStackClusterRef == nil || native.Spec.OpenStackClusterRef.Name != target.Name {
		return fmt.Errorf("%w: AAP updates require matching MachineSet UID and explicit selected native context", errRegionalMachineContext)
	}
	if native.Spec.IdentityRef != nil && !sameRegionalIdentityReference(*native.Spec.IdentityRef, target.Spec.IdentityRef) {
		return fmt.Errorf("%w: native Machine identity differs from the selected template context", errRegionalMachineContext)
	}
	return nil
}

func (r *OpenStackMachineReconciler) checkRegionalMachineServer(ctx context.Context, native *infrav1.OpenStackMachine, target *infrav1.OpenStackCluster) error {
	server, err := r.getMachineServer(ctx, native)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return &regionalReadError{message: "Cannot inspect the native server snapshot; selected infrastructure is retained.", cause: err}
	}
	return validateRegionalMachineServer(server, native, target)
}
