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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	utils "sigs.k8s.io/cluster-api-provider-openstack/pkg/utils/controllers"
)

// The CAPI Machine normally outlives its infrastructure. Recovery/forced deletion
// can leave native children behind, so an empty CAPI list is not absence proof.
func (r *OpenStackClusterReconciler) hasResidualRegionalMachineConsumers(ctx context.Context, cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster) (bool, error) {
	reader := r.clusterAPIReader()
	machines := &infrav1.OpenStackMachineList{}
	if err := reader.List(ctx, machines, client.InNamespace(cluster.Namespace)); err != nil {
		return false, &regionalReadError{message: "Cannot inspect residual native machines; infrastructure is retained.", cause: err}
	}
	for i := range machines.Items {
		busy, err := residualNativeMachineMayUse(ctx, reader, cluster, target, &machines.Items[i])
		if busy || err != nil {
			return busy, err
		}
	}
	servers := &infrav1alpha1.OpenStackServerList{}
	if err := reader.List(ctx, servers, client.InNamespace(cluster.Namespace)); err != nil {
		return false, &regionalReadError{message: "Cannot inspect residual native servers; infrastructure is retained.", cause: err}
	}
	for i := range servers.Items {
		busy, err := residualNativeServerMayUse(ctx, reader, cluster, target, &servers.Items[i])
		if busy || err != nil {
			return busy, err
		}
	}
	return false, nil
}

func residualNativeMachineMayUse(ctx context.Context, reader client.Reader, cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster, native *infrav1.OpenStackMachine) (bool, error) {
	if native.Spec.OpenStackClusterRef != nil {
		name, err := utils.OpenStackClusterNameForRef(cluster, native.Spec.OpenStackClusterRef)
		if err != nil {
			return true, &regionalReadError{message: "A residual native machine has an invalid context reference; infrastructure is retained.", cause: err}
		}
		return name == target.Name, nil
	}
	if native.Labels[clusterv1.ClusterNameLabel] == cluster.Name {
		return true, nil
	}
	for _, ref := range native.OwnerReferences {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil || gv.Group != clusterv1.GroupVersion.Group || ref.Kind != "Machine" {
			continue
		}
		machine := &clusterv1.Machine{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: native.Namespace, Name: ref.Name}, machine); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, &regionalReadError{message: "Cannot classify an orphan native machine; infrastructure is retained.", cause: err}
		}
		if !nativeMachineOwnedBy(native, machine) || machine.Spec.ClusterName == "" || machine.Spec.ClusterName != machine.Labels[clusterv1.ClusterNameLabel] {
			return true, nil
		}
		return machine.Spec.ClusterName == cluster.Name, nil
	}
	return true, nil
}

func residualNativeServerMayUse(ctx context.Context, reader client.Reader, cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster, server *infrav1alpha1.OpenStackServer) (bool, error) {
	for _, ref := range server.OwnerReferences {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil || gv.Group != infrav1.SchemeGroupVersion.Group {
			continue
		}
		switch ref.Kind {
		case openStackMachineKind:
			native := &infrav1.OpenStackMachine{}
			if err := reader.Get(ctx, client.ObjectKey{Namespace: server.Namespace, Name: ref.Name}, native); err != nil {
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				return false, &regionalReadError{message: "Cannot classify a residual server's native owner; infrastructure is retained.", cause: err}
			}
			if ref.UID == "" || ref.UID != native.UID {
				return true, nil
			}
			return residualNativeMachineMayUse(ctx, reader, cluster, target, native)
		case "OpenStackCluster":
			parent := &infrav1.OpenStackCluster{}
			if err := reader.Get(ctx, client.ObjectKey{Namespace: server.Namespace, Name: ref.Name}, parent); err != nil {
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				return false, &regionalReadError{message: "Cannot classify a residual server's cluster owner; infrastructure is retained.", cause: err}
			}
			if ref.UID == "" || ref.UID != parent.UID {
				return true, nil
			}
			return !isOwnedBastionServer(server, parent), nil
		}
	}
	return true, nil
}

// Recognized bastions are cleaned by their native cluster's existing delete path,
// not counted as worker consumers (which would deadlock ordinary cluster deletion).
func isOwnedBastionServer(server *infrav1alpha1.OpenStackServer, parent *infrav1.OpenStackCluster) bool {
	for _, ref := range parent.OwnerReferences {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err == nil && gv.Group == clusterv1.GroupVersion.Group && ref.Kind == capiClusterKind && ref.Name != "" && ref.UID != "" && server.Name == bastionName(ref.Name) {
			return true
		}
	}
	return false
}
