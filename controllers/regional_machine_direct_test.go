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
	"testing"

	"github.com/go-logr/logr"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
)

type regionalStaleServerClient struct {
	client.Client
	cached *infrav1alpha1.OpenStackServer
}

func (c regionalStaleServerClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if server, ok := object.(*infrav1alpha1.OpenStackServer); ok && key == client.ObjectKeyFromObject(c.cached) {
		c.cached.DeepCopyInto(server)
		return nil
	}
	return c.Client.Get(ctx, key, object, options...)
}

func TestRegionalMachineDirectServerAuthorization(t *testing.T) {
	for _, change := range []string{"identity changed", "foreign owner UID"} {
		t.Run(change, func(t *testing.T) {
			f := newRegionalMachineFixture()
			cached := &infrav1alpha1.OpenStackServer{
				ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}},
				Spec:       infrav1alpha1.OpenStackServerSpec{IdentityRef: f.warsaw.Spec.IdentityRef},
			}
			live := cached.DeepCopy()
			if change == "identity changed" {
				live.Spec.IdentityRef = f.paris.Spec.IdentityRef
			} else {
				live.OwnerReferences[0].UID = "previous-native"
			}
			cl := regionalMachineClient(t, append(f.objects(), live)...)
			factory := &regionalRecordingFactory{err: errors.New("must not create a scope from cached server authorization")}
			r := &OpenStackMachineReconciler{Client: regionalStaleServerClient{Client: cl, cached: cached}, APIReader: cl, ScopeFactory: factory}
			_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
			if !errors.Is(err, errRegionalMachineContext) || factory.calls != 0 {
				t.Errorf("cached server authorized the live foreign snapshot: error=%v scope calls=%d", err, factory.calls)
			}
		})
	}
}

func TestRegionalTemplateAAPDirectServerAuthorization(t *testing.T) {
	for _, change := range []string{"identity changed", "foreign owner UID"} {
		t.Run(change, func(t *testing.T) {
			f := newRegionalMachineFixture()
			f.template.Spec.Template.Spec.Ports = []infrav1.PortOpts{{ResolvedPortSpecFields: infrav1.ResolvedPortSpecFields{AllowedAddressPairs: []infrav1.AddressPair{{IPAddress: "192.0.2.5"}}}}}
			ms := &clusterv1.MachineSet{
				ObjectMeta: metav1.ObjectMeta{Namespace: f.cluster.Namespace, Name: "workers-ms", UID: "ms-uid", Labels: map[string]string{clusterv1.ClusterNameLabel: f.cluster.Name}},
				Spec:       clusterv1.MachineSetSpec{ClusterName: f.cluster.Name, Template: clusterv1.MachineTemplateSpec{Spec: clusterv1.MachineSpec{InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: infrav1.GroupName, Kind: "OpenStackMachineTemplate", Name: f.template.Name}}}},
			}
			f.machine.OwnerReferences = []metav1.OwnerReference{{APIVersion: clusterv1.GroupVersion.String(), Kind: "MachineSet", Name: ms.Name, UID: ms.UID}}
			cached := &infrav1alpha1.OpenStackServer{
				ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}},
				Spec:       infrav1alpha1.OpenStackServerSpec{IdentityRef: f.warsaw.Spec.IdentityRef},
				Status:     infrav1alpha1.OpenStackServerStatus{Resources: &infrav1alpha1.ServerResources{Ports: []infrav1.PortStatus{{ID: "warsaw-port"}}}},
			}
			live := cached.DeepCopy()
			if change == "identity changed" {
				live.Spec.IdentityRef = f.paris.Spec.IdentityRef
			} else {
				live.OwnerReferences[0].UID = "previous-native"
			}
			cl := regionalMachineClient(t, append(f.objects(), ms, live)...)
			mock := scope.NewMockScopeFactory(gomock.NewController(t), "project")
			// Any UpdatePort call fails: cached server data cannot authorize writes.
			r := &OpenStackMachineTemplateReconciler{Client: regionalStaleServerClient{Client: cl, cached: cached}, APIReader: cl}
			err := r.reconcileAllowedAddressPairs(context.Background(), scope.NewWithLogger(mock, logr.Discard()), f.cluster.Name, f.template)
			if !errors.Is(err, errRegionalMachineContext) {
				t.Errorf("cached server authorized live foreign AAP snapshot: %v", err)
			}
			stored := &infrav1.OpenStackMachine{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), stored); err != nil {
				t.Fatal(err)
			}
			if stored.Annotations[annotationAllowedAddressPairs] != "" {
				t.Error("foreign live server was marked applied")
			}
		})
	}
}
