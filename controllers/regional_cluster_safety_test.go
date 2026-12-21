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
	"strings"
	"testing"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
)

func setRegionalWorkerEndpoint(cluster *clusterv1.Cluster, target *infrav1.OpenStackCluster) {
	cluster.Spec.ControlPlaneEndpoint = clusterv1.APIEndpoint{Host: "192.0.2.10", Port: 6443}
	target.Spec.ControlPlaneEndpoint = &clusterv1.APIEndpoint{Host: cluster.Spec.ControlPlaneEndpoint.Host, Port: cluster.Spec.ControlPlaneEndpoint.Port}
	target.Spec.APIServer = &infrav1.APIServer{EnableFloatingIP: ptr.To(false), ManagedLoadBalancer: &infrav1.APIServerLoadBalancer{Enabled: ptr.To(false)}}
}

func TestRegionalClusterSafetyGuards(t *testing.T) {
	for _, scenario := range []string{
		"valid-worker", "secondary-bastion", "canonical-bastion", "shared-bastion", "identity-overlap", "secondary-lb",
		"secondary-default-floating-ip", "secondary-endpoint-missing", "secondary-endpoint-different", "single-extra-bastion", "single-extra-floating-ip", "single-canonical-bastion", "unknown-canonical",
	} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			setRegionalWorkerEndpoint(cluster, warsaw)
			target := warsaw
			objects := []client.Object{cluster}
			wantUnsafe := scenario != "valid-worker" && scenario != "single-canonical-bastion"
			switch scenario {
			case "secondary-bastion", "single-extra-bastion":
				warsaw.Spec.Bastion = &infrav1.Bastion{Enabled: ptr.To(true)}
			case "canonical-bastion", "single-canonical-bastion":
				paris.Spec.Bastion = &infrav1.Bastion{Enabled: ptr.To(true)}
			case "shared-bastion":
				objects = append(objects, &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{Name: bastionName(cluster.Name), Namespace: cluster.Namespace}})
			case "identity-overlap":
				warsaw.Spec.IdentityRef = paris.Spec.IdentityRef
			case "secondary-lb":
				warsaw.Spec.APIServer.ManagedLoadBalancer.Enabled = ptr.To(true)
			case "secondary-default-floating-ip", "single-extra-floating-ip":
				warsaw.Spec.APIServer.EnableFloatingIP = nil
			case "secondary-endpoint-missing":
				warsaw.Spec.ControlPlaneEndpoint = nil
			case "secondary-endpoint-different":
				warsaw.Spec.ControlPlaneEndpoint.Host = "192.0.2.99"
			case "unknown-canonical":
				cluster.Spec.InfrastructureRef.Name = ""
			}
			switch scenario {
			case "single-extra-bastion", "single-extra-floating-ip", "unknown-canonical":
				objects = append(objects, warsaw)
			case "single-canonical-bastion":
				target = paris
				objects = append(objects, paris)
			default:
				objects = append(objects, paris, warsaw)
			}
			reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
			err := validateRegionalClusterContext(t.Context(), reader, cluster, target)
			if wantUnsafe && !errors.Is(err, errUnsafeRegionalContext) {
				t.Fatalf("unsafe %s context must be blocked; err=%v", scenario, err)
			}
			if !wantUnsafe && err != nil {
				t.Fatalf("supported %s context must remain usable: %v", scenario, err)
			}
		})
	}
}

func TestRegionalClusterSafetyRejectsDifferentTargetSnapshot(t *testing.T) {
	for _, scenario := range []string{"bastion-spec-changed", "identity-spec-changed", "uid-recreated", "resource-version-changed"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			setRegionalWorkerEndpoint(cluster, warsaw)
			listed := warsaw.DeepCopy()
			switch scenario {
			case "bastion-spec-changed":
				warsaw.Spec.Bastion = &infrav1.Bastion{Enabled: ptr.To(true)}
			case "identity-spec-changed":
				warsaw.Spec.IdentityRef = paris.Spec.IdentityRef
			case "uid-recreated":
				listed.UID = types.UID("replacement-context")
			case "resource-version-changed":
				warsaw.ResourceVersion = "10"
				listed.ResourceVersion = "11"
			}
			reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, paris, listed).Build()
			if err := validateRegionalClusterContext(t.Context(), reader, cluster, warsaw); err == nil {
				t.Fatalf("%s cannot authorize cloud operations from a different snapshot", scenario)
			}
		})
	}
}

type regionalGuardScopeFactory struct{ calls int }

func (f *regionalGuardScopeFactory) NewClientScopeFromObject(context.Context, client.Client, []byte, logr.Logger, ...infrav1.IdentityRefProvider) (scope.Scope, error) {
	f.calls++
	return nil, errors.New("unexpected cloud authentication")
}

func TestRegionalClusterSafetyPrecedesCloudAuthentication(t *testing.T) {
	scheme, cluster, paris, warsaw := regionalClusterFixture(t)
	setRegionalWorkerEndpoint(cluster, warsaw)
	paris.Spec.Bastion = &infrav1.Bastion{Enabled: ptr.To(true)}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(paris, warsaw).WithObjects(cluster, paris, warsaw).Build()
	factory := &regionalGuardScopeFactory{}
	r := &OpenStackClusterReconciler{Client: c, APIReader: c, ScopeFactory: factory}
	result, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(warsaw)})
	if err != nil || result.RequeueAfter <= 0 || factory.calls != 0 {
		t.Fatalf("unsafe context must stop before cloud authentication; result=%+v err=%v calls=%d", result, err, factory.calls)
	}
	stored := &infrav1.OpenStackCluster{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(warsaw), stored); err != nil {
		t.Fatal(err)
	}
	for _, condition := range stored.Status.Conditions {
		if condition.Type == clusterv1.ReadyCondition && condition.Status == metav1.ConditionFalse && condition.Reason == regionalContextNotSupportedReason {
			return
		}
	}
	t.Fatal("unsafe context must expose an actionable Ready=False condition")
}

func TestRegionalClusterRejectsStaleAndForeignOwnerBeforeCloudCalls(t *testing.T) {
	for _, scenario := range []string{"foreign-target-owner", "stale-owner-cache"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			setRegionalWorkerEndpoint(cluster, warsaw)
			actualCluster := cluster.DeepCopy()
			if scenario == "foreign-target-owner" {
				warsaw.OwnerReferences[0].UID = types.UID("foreign-cluster")
			} else {
				actualCluster.UID = types.UID("replacement-cluster")
			}
			cached := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(paris, warsaw).WithObjects(cluster, paris, warsaw).Build()
			direct := fake.NewClientBuilder().WithScheme(scheme).WithObjects(actualCluster, paris, warsaw).Build()
			factory := &regionalGuardScopeFactory{}
			r := &OpenStackClusterReconciler{Client: cached, APIReader: direct, ScopeFactory: factory}
			_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(warsaw)})
			if factory.calls != 0 {
				t.Fatalf("%s ownership cannot authorize a cloud call; err=%v", scenario, err)
			}
		})
	}
}

type regionalFailingReader struct {
	client.Reader
	operation string
	failure   error
}

func (r regionalFailingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.operation == "list" {
		return r.failure
	}
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return fmt.Errorf("reading test list: %w", err)
	}
	return nil
}

func (r regionalFailingReader) Get(ctx context.Context, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
	if _, nativeMachine := object.(*infrav1.OpenStackMachine); nativeMachine && r.operation == "get" {
		return r.failure
	}
	if err := r.Reader.Get(ctx, key, object, opts...); err != nil {
		return fmt.Errorf("reading test object: %w", err)
	}
	return nil
}

func TestRegionalClusterConsumersUseAuthoritativeEvidence(t *testing.T) {
	scheme, cluster, paris, warsaw := regionalClusterFixture(t)
	machine := regionalCAPIMachine(cluster, "warsaw-worker", "OpenStackMachine")
	native := regionalOpenStackMachine(machine, warsaw.Name)
	stale := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, paris, warsaw).Build()
	authoritative := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, paris, warsaw, machine, native).Build()
	r := &OpenStackClusterReconciler{Client: stale, APIReader: authoritative}
	busy, err := r.hasRegionalMachineConsumers(t.Context(), cluster, warsaw)
	if err != nil || !busy {
		t.Fatalf("direct evidence of a Warsaw consumer must override an empty cache: busy=%t err=%v", busy, err)
	}
	for _, operation := range []string{"list", "get"} {
		failure := apierrors.NewForbidden(schema.GroupResource{Group: infrav1.SchemeGroupVersion.Group, Resource: "openstackmachines"}, machine.Name, errors.New("SECRET-CANARY"))
		r.APIReader = regionalFailingReader{Reader: authoritative, operation: operation, failure: failure}
		_, err := r.hasRegionalMachineConsumers(t.Context(), cluster, warsaw)
		if !errors.Is(err, failure) || !apierrors.IsForbidden(err) || strings.Contains(err.Error(), "SECRET-CANARY") {
			t.Fatalf("%s failure must preserve identity without payloads; err=%v", operation, err)
		}
	}
}

func TestRegionalClusterConsumersRetainTerminatingAndInconsistentBindings(t *testing.T) {
	for _, scenario := range []string{"terminating", "foreign-machine-owner", "inconsistent-membership", "invalid-ref"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			machine := regionalCAPIMachine(cluster, "worker", "OpenStackMachine")
			native := regionalOpenStackMachine(machine, warsaw.Name)
			switch scenario {
			case "terminating":
				now := metav1.Now()
				machine.DeletionTimestamp = &now
				machine.Finalizers = []string{"test.example/native-cleanup"}
			case "foreign-machine-owner":
				native.OwnerReferences[0].UID = types.UID("another-machine")
			case "inconsistent-membership":
				machine.Labels[clusterv1.ClusterNameLabel] = "another-cluster"
			case "invalid-ref":
				native.Spec.OpenStackClusterRef.Name = ""
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, paris, warsaw, machine, native).Build()
			r := &OpenStackClusterReconciler{Client: c}
			busy, err := r.hasRegionalMachineConsumers(t.Context(), cluster, warsaw)
			if !busy && err == nil {
				t.Fatalf("%s evidence cannot authorize infrastructure deletion", scenario)
			}
		})
	}
}

func TestRegionalClusterResidualNativeConsumers(t *testing.T) {
	for _, scenario := range []string{"orphan-selected-machine", "orphan-legacy-machine", "orphan-server", "other-selected-machine", "other-selected-server", "owned-bastion"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			machine := regionalCAPIMachine(cluster, "residual-worker", "OpenStackMachine")
			native := regionalOpenStackMachine(machine, warsaw.Name)
			native.Labels = map[string]string{clusterv1.ClusterNameLabel: cluster.Name}
			server := &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{
				Name: native.Name, Namespace: native.Namespace, Labels: map[string]string{clusterv1.ClusterNameLabel: cluster.Name},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: openStackMachineKind, Name: native.Name, UID: native.UID}},
			}}
			objects := []client.Object{cluster, paris, warsaw}
			target := warsaw
			wantBusy := true
			switch scenario {
			case "orphan-selected-machine":
				objects = append(objects, native)
			case "orphan-legacy-machine":
				native.Spec.OpenStackClusterRef = nil
				objects = append(objects, native)
			case "orphan-server":
				objects = append(objects, server)
			case "other-selected-machine":
				native.Spec.OpenStackClusterRef.Name = paris.Name
				objects = append(objects, native)
				wantBusy = false
			case "other-selected-server":
				native.Spec.OpenStackClusterRef.Name = paris.Name
				objects = append(objects, native, server)
				wantBusy = false
			case "owned-bastion":
				server.Name = bastionName(cluster.Name)
				server.OwnerReferences = []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackCluster", Name: paris.Name, UID: paris.UID}}
				objects = append(objects, server)
				target = paris
				wantBusy = false
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
			r := &OpenStackClusterReconciler{Client: c}
			busy, err := r.hasRegionalMachineConsumers(t.Context(), cluster, target)
			if err != nil || busy != wantBusy {
				t.Fatalf("%s residual evidence classification: busy=%t want=%t err=%v", scenario, busy, wantBusy, err)
			}
		})
	}
}

func TestRegionalClusterResumeMappingPreservesOwnershipAndScope(t *testing.T) {
	for _, scenario := range []string{"both-regions", "deleting-region", "paused-region", "externally-managed-region", "watch-mismatch", "foreign-owner", "legacy-canonical"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			for _, context := range []*infrav1.OpenStackCluster{paris, warsaw} {
				context.Labels = map[string]string{clusterv1.WatchLabel: "test"}
			}
			want := 2
			switch scenario {
			case "deleting-region":
				now := metav1.Now()
				warsaw.DeletionTimestamp = &now
				warsaw.Finalizers = []string{infrav1.ClusterFinalizer}
			case "paused-region":
				// Paused contexts must still reconcile to report the Paused condition.
				warsaw.Annotations = map[string]string{"cluster.x-k8s.io/paused": ""}
			case "externally-managed-region":
				warsaw.Annotations = map[string]string{"cluster.x-k8s.io/managed-by": "external"}
				want = 1
			case "watch-mismatch":
				warsaw.Labels[clusterv1.WatchLabel] = "another-controller"
				want = 1
			case "foreign-owner":
				warsaw.OwnerReferences[0].UID = types.UID("another-cluster")
				want = 1
			case "legacy-canonical":
				cluster.Spec.InfrastructureRef.Kind = "OpenStackCluster"
				paris.OwnerReferences = nil
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, paris, warsaw).Build()
			r := &OpenStackClusterReconciler{Client: c, WatchFilterValue: "test"}
			requests := r.ClusterToOwnedOpenStackClusters(t.Context(), cluster)
			if len(requests) != want || requests[0].Name != paris.Name {
				t.Fatalf("%s resume mapping must select exactly owned in-scope contexts; requests=%v", scenario, requests)
			}
		})
	}
}
