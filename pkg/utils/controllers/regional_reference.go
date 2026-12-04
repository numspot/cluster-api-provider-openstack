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
	"fmt"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

// OpenStackClusterNameForRef returns the selected infrastructure context name.
// A nil reference preserves the owning Cluster's canonical infrastructureRef;
// an explicit empty or invalid name is an error and never falls back to it.
// This only selects a name. GetInfraClusterWithRef also validates ownership.
func OpenStackClusterNameForRef(ownerCluster *clusterv1.Cluster, ref *infrav1.OpenStackClusterReference) (string, error) {
	if ownerCluster == nil {
		return "", fmt.Errorf("owning CAPI Cluster is required to select an OpenStackCluster")
	}
	if ref == nil {
		return ownerCluster.Spec.InfrastructureRef.Name, nil
	}
	if len(validation.IsDNS1123Subdomain(ref.Name)) != 0 {
		return "", fmt.Errorf("openStackClusterRef.name must be a valid non-empty Kubernetes object name")
	}
	return ref.Name, nil
}

// GetInfraClusterWithRef resolves the selected OpenStackCluster using reader.
// A nil reference preserves the legacy canonical typed fetch, including its
// errors and lack of additional ownership checks. An explicit reference must
// resolve in the owning CAPI Cluster's namespace and have a Cluster owner
// reference matching its group, kind, name and UID. The CAPI owner need not be
// the controller owner, so Composite dual ownership is supported.
//
// Missing, unreadable or foreign targets never fall back to the canonical
// context. Deleting targets are returned: callers must distinguish provisioning
// from cleanup. A caller requiring a live ownership check should supply its
// API reader rather than a cached client.
func GetInfraClusterWithRef(ctx context.Context, reader client.Reader, ownerCluster *clusterv1.Cluster, ref *infrav1.OpenStackClusterReference) (*infrav1.OpenStackCluster, error) {
	name, err := OpenStackClusterNameForRef(ownerCluster, ref)
	if err != nil {
		return nil, err
	}
	if ref != nil && (ownerCluster.Namespace == "" || ownerCluster.Name == "" || ownerCluster.UID == "") {
		return nil, fmt.Errorf("owning CAPI Cluster namespace, name and UID are required for an explicit openStackClusterRef")
	}

	target := &infrav1.OpenStackCluster{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: ownerCluster.Namespace, Name: name}, target); err != nil {
		if ref == nil {
			return nil, err
		}
		// Keep errors.Is/As and Kubernetes API error classification without
		// copying arbitrary reader payloads into conditions or diagnostics.
		return nil, &infraClusterReferenceReadError{name: name, cause: err}
	}
	if ref == nil {
		return target, nil
	}

	for _, owner := range target.OwnerReferences {
		gv, err := schema.ParseGroupVersion(owner.APIVersion)
		if err == nil && gv.Group == clusterv1.GroupVersion.Group && gv.Version != "" &&
			owner.Kind == "Cluster" && owner.Name == ownerCluster.Name && owner.UID == ownerCluster.UID {
			return target, nil
		}
	}
	return nil, fmt.Errorf("selected OpenStackCluster %q must have a CAPI Cluster owner reference matching the owning Cluster group, kind, name and UID", name)
}

type infraClusterReferenceReadError struct {
	name  string
	cause error
}

func (e *infraClusterReferenceReadError) Error() string {
	return fmt.Sprintf("failed to read explicitly selected OpenStackCluster %q", e.name)
}

func (e *infraClusterReferenceReadError) Unwrap() error {
	return e.cause
}
