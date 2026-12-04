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
	"sort"

	"k8s.io/apimachinery/pkg/runtime/schema"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

const (
	regionalMachineContextIndex  = "capo.machine.selectedContext"
	regionalTemplateContextIndex = "capo.template.selectedContext"
	regionalTemplateOwnerIndex   = "capo.template.ownerCluster"
	canonicalMachineContextKey   = "canonical"
)

func regionalContextKey(ref *infrav1.OpenStackClusterReference) string {
	if ref == nil {
		return canonicalMachineContextKey
	}
	return "explicit/" + ref.Name
}

func regionalMachineContextKeys(object client.Object) []string {
	native, ok := object.(*infrav1.OpenStackMachine)
	if !ok {
		return nil
	}
	return []string{regionalContextKey(native.Spec.OpenStackClusterRef)}
}

func regionalTemplateContextKeys(object client.Object) []string {
	template, ok := object.(*infrav1.OpenStackMachineTemplate)
	if !ok {
		return nil
	}
	return []string{regionalContextKey(template.Spec.Template.Spec.OpenStackClusterRef)}
}

func regionalTemplateOwnerKeys(object client.Object) []string {
	keys := []string{}
	for _, ref := range object.GetOwnerReferences() {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err == nil && gv.Group == clusterv1.GroupVersion.Group && ref.Kind == capiClusterKind {
			keys = append(keys, ref.Name)
		}
	}
	return keys
}

func sortedRegionalRequests(selected map[client.ObjectKey]bool) []reconcile.Request {
	keys := make([]client.ObjectKey, 0, len(selected))
	for key := range selected {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Namespace != keys[j].Namespace {
			return keys[i].Namespace < keys[j].Namespace
		}
		return keys[i].Name < keys[j].Name
	})
	requests := make([]reconcile.Request, 0, len(keys))
	for _, key := range keys {
		requests = append(requests, reconcile.Request{NamespacedName: key})
	}
	return requests
}

// Mappers are wake-up hints only. Direct ownership/deletion decisions are repeated
// by Reconcile using the API reader; labels and indexes never authorize adoption.
func (r *OpenStackMachineReconciler) regionalMachineRequestForCluster(ctx context.Context, machine *clusterv1.Machine, clusterName string) bool {
	ref := machine.Spec.InfrastructureRef
	if ref.APIGroup != infrav1.GroupName || ref.Kind != openStackMachineKind {
		return false
	}
	native := &infrav1.OpenStackMachine{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: machine.Namespace, Name: ref.Name}, native); err != nil || annotations.IsExternallyManaged(native) ||
		(r.WatchFilterValue != "" && native.Labels[clusterv1.WatchLabel] != r.WatchFilterValue) {
		return false
	}
	return native.Spec.OpenStackClusterRef == nil || (nativeMachineOwnedBy(native, machine) && machine.Spec.ClusterName == clusterName)
}

func (r *OpenStackMachineReconciler) regionalMachineClusterForMapping(ctx context.Context, native *infrav1.OpenStackMachine) (*clusterv1.Cluster, error) {
	machine, err := util.GetOwnerMachine(ctx, r.Client, native.ObjectMeta)
	if err != nil || machine == nil {
		return nil, err
	}
	if native.Spec.OpenStackClusterRef != nil && (!nativeMachineOwnedBy(native, machine) || machine.Spec.ClusterName != machine.Labels[clusterv1.ClusterNameLabel]) {
		return nil, nil
	}
	return util.GetClusterFromMetadata(ctx, r.Client, machine.ObjectMeta)
}

func (r *OpenStackMachineReconciler) requestsForSelectedOpenStackCluster(ctx context.Context, target *infrav1.OpenStackCluster) []reconcile.Request {
	if !regionalMachineObjectAllowed(target, r.WatchFilterValue) {
		return nil
	}
	selected := map[client.ObjectKey]bool{}
	for _, key := range []string{"explicit/" + target.Name, canonicalMachineContextKey} {
		natives := &infrav1.OpenStackMachineList{}
		if err := r.Client.List(ctx, natives, client.InNamespace(target.Namespace), client.MatchingFields{regionalMachineContextIndex: key}); err != nil {
			return nil
		}
		for i := range natives.Items {
			native := &natives.Items[i]
			if !regionalMachineObjectAllowed(native, r.WatchFilterValue) {
				continue
			}
			cluster, err := r.regionalMachineClusterForMapping(ctx, native)
			if err != nil || cluster == nil || annotations.IsPaused(cluster, native) {
				continue
			}
			if native.Spec.OpenStackClusterRef == nil {
				if cluster.Spec.InfrastructureRef.Name != target.Name {
					continue
				}
			} else if !nativeContextOwnedBy(target, cluster) {
				continue
			}
			selected[client.ObjectKeyFromObject(native)] = true
		}
	}
	return sortedRegionalRequests(selected)
}

func (r *OpenStackMachineTemplateReconciler) templateClusterForMapping(ctx context.Context, template *infrav1.OpenStackMachineTemplate) (*clusterv1.Cluster, error) {
	if template.Spec.Template.Spec.OpenStackClusterRef != nil {
		return regionalTemplateOwner(ctx, r.Client, template)
	}
	return util.GetOwnerCluster(ctx, r.Client, template.ObjectMeta)
}

func (r *OpenStackMachineTemplateReconciler) OpenStackClusterToOpenStackMachineTemplates(ctx context.Context, object client.Object) []reconcile.Request {
	target, ok := object.(*infrav1.OpenStackCluster)
	if !ok || !regionalMachineObjectAllowed(target, r.WatchFilterValue) {
		return nil
	}
	selected := map[client.ObjectKey]bool{}
	for _, key := range []string{"explicit/" + target.Name, canonicalMachineContextKey} {
		templates := &infrav1.OpenStackMachineTemplateList{}
		if err := r.Client.List(ctx, templates, client.InNamespace(target.Namespace), client.MatchingFields{regionalTemplateContextIndex: key}); err != nil {
			return nil
		}
		for i := range templates.Items {
			template := &templates.Items[i]
			if !regionalMachineObjectAllowed(template, r.WatchFilterValue) || !template.DeletionTimestamp.IsZero() {
				continue
			}
			cluster, err := r.templateClusterForMapping(ctx, template)
			if err != nil || cluster == nil || annotations.IsPaused(cluster, template) {
				continue
			}
			if template.Spec.Template.Spec.OpenStackClusterRef == nil {
				if cluster.Spec.InfrastructureRef.Name != target.Name {
					continue
				}
			} else if !nativeContextOwnedBy(target, cluster) {
				continue
			}
			selected[client.ObjectKeyFromObject(template)] = true
		}
	}
	return sortedRegionalRequests(selected)
}

func (r *OpenStackMachineTemplateReconciler) ClusterToOpenStackMachineTemplates(ctx context.Context, object client.Object) []reconcile.Request {
	cluster, ok := object.(*clusterv1.Cluster)
	if !ok {
		return nil
	}
	templates := &infrav1.OpenStackMachineTemplateList{}
	if err := r.Client.List(ctx, templates, client.InNamespace(cluster.Namespace), client.MatchingFields{regionalTemplateOwnerIndex: cluster.Name}); err != nil {
		return nil
	}
	selected := map[client.ObjectKey]bool{}
	for i := range templates.Items {
		template := &templates.Items[i]
		if !regionalMachineObjectAllowed(template, r.WatchFilterValue) || annotations.IsPaused(cluster, template) || !template.DeletionTimestamp.IsZero() {
			continue
		}
		owner, err := r.templateClusterForMapping(ctx, template)
		if err != nil || owner == nil || owner.UID != cluster.UID {
			continue
		}
		selected[client.ObjectKeyFromObject(template)] = true
	}
	return sortedRegionalRequests(selected)
}
