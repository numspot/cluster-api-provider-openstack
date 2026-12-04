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
	"errors"
	"testing"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/clients"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
)

// Reaching networking.NewService proves deletion passed the consumer barrier.
// Returning an error there prevents every cloud read or mutation in these tests.
type regionalDeletionScope struct {
	scope.Scope
	failure error
}

func (s regionalDeletionScope) NewNetworkClient() (clients.NetworkClient, error) {
	return nil, s.failure
}

func regionalClusterFixture(t *testing.T) (*runtime.Scheme, *clusterv1.Cluster, *infrav1.OpenStackCluster, *infrav1.OpenStackCluster) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clusterv1.AddToScheme, infrav1.AddToScheme, infrav1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "test", UID: types.UID("cluster-uid")}}
	cluster.Spec.InfrastructureRef = clusterv1.ContractVersionedObjectReference{
		APIGroup: infrav1.SchemeGroupVersion.Group,
		Kind:     "CompositeCluster",
		Name:     "demo-infra",
	}
	makeContext := func(name, region string) *infrav1.OpenStackCluster {
		target := &infrav1.OpenStackCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, UID: types.UID(name + "-uid"), OwnerReferences: []metav1.OwnerReference{{
				APIVersion: clusterv1.GroupVersion.String(), Kind: "Cluster", Name: cluster.Name, UID: cluster.UID,
			}}},
			Spec: infrav1.OpenStackClusterSpec{IdentityRef: infrav1.OpenStackIdentityReference{Name: "credentials-" + region, CloudName: region, Region: region}},
		}
		// Exercise the regional guards after pause-condition initialization.
		conditions.Set(target, metav1.Condition{Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse, Reason: clusterv1.NotPausedReason})
		return target
	}
	return scheme, cluster, makeContext("demo-infra", "Paris"), makeContext("demo-infra-waw", "Warsaw")
}

func regionalCAPIMachine(cluster *clusterv1.Cluster, name, infrastructureKind string) *clusterv1.Machine {
	return &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, UID: types.UID(name + "-uid"), Labels: map[string]string{clusterv1.ClusterNameLabel: cluster.Name}},
		Spec: clusterv1.MachineSpec{ClusterName: cluster.Name, InfrastructureRef: clusterv1.ContractVersionedObjectReference{
			APIGroup: infrav1.SchemeGroupVersion.Group, Kind: infrastructureKind, Name: name,
		}},
	}
}

func regionalOpenStackMachine(machine *clusterv1.Machine, target string) *infrav1.OpenStackMachine {
	result := &infrav1.OpenStackMachine{ObjectMeta: metav1.ObjectMeta{
		Name: machine.Name, Namespace: machine.Namespace, UID: types.UID(machine.Name + "-infra-uid"),
		OwnerReferences: []metav1.OwnerReference{{APIVersion: clusterv1.GroupVersion.String(), Kind: "Machine", Name: machine.Name, UID: machine.UID}},
	}}
	if target != "" {
		result.Spec.OpenStackClusterRef = &infrav1.OpenStackClusterReference{Name: target}
	}
	return result
}

func TestRegionalClusterDeletionDoesNotWaitForOtherContexts(t *testing.T) {
	for _, kind := range []string{"OpenStackMachine", "OscMachine", "foreign-api-group"} {
		t.Run(kind, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			machine := regionalCAPIMachine(cluster, "paris-worker", kind)
			if kind == "foreign-api-group" {
				machine.Spec.InfrastructureRef.APIGroup = "foreign.infrastructure.example.test"
				machine.Spec.InfrastructureRef.Kind = "OpenStackMachine"
			}
			objects := []client.Object{cluster, paris, warsaw, machine}
			if kind == "OpenStackMachine" {
				objects = append(objects, regionalOpenStackMachine(machine, paris.Name))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
			r := &OpenStackClusterReconciler{Client: c}
			cloudBarrier := errors.New("test cloud barrier")
			result, err := r.reconcileDelete(t.Context(), scope.NewWithLogger(regionalDeletionScope{failure: cloudBarrier}, logr.Discard()), cluster, warsaw)
			if !errors.Is(err, cloudBarrier) {
				t.Fatalf("Warsaw must pass consumer barrier despite %s Paris worker; result=%+v, err=%v", kind, result, err)
			}
		})
	}
}

func TestRegionalClusterDeletionRetainsCanonicalAndUnknownConsumers(t *testing.T) {
	for _, scenario := range []string{"canonical", "legacy-unclassified", "missing-infrastructure"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, cluster, paris, warsaw := regionalClusterFixture(t)
			machine := regionalCAPIMachine(cluster, "worker", "OpenStackMachine")
			objects := []client.Object{cluster, paris, warsaw, machine}
			target := warsaw
			switch scenario {
			case "canonical":
				target = paris
				objects = append(objects, regionalOpenStackMachine(machine, paris.Name))
			case "legacy-unclassified":
				objects = append(objects, regionalOpenStackMachine(machine, ""))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
			r := &OpenStackClusterReconciler{Client: c}
			result, err := r.reconcileDelete(t.Context(), scope.NewWithLogger(regionalDeletionScope{failure: errors.New("unexpected cloud call")}, logr.Discard()), cluster, target)
			if err != nil || result.RequeueAfter <= 0 {
				t.Fatalf("%s evidence must retain infrastructure; result=%+v, err=%v", scenario, result, err)
			}
		})
	}
}
