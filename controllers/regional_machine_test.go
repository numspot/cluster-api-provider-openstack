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
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/gophercloud/gophercloud/v2/openstack/compute/v2/flavors"
	"github.com/gophercloud/gophercloud/v2/openstack/image/v2/images"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
)

type regionalMachineFixture struct {
	cluster       *clusterv1.Cluster
	paris, warsaw *infrav1.OpenStackCluster
	machine       *clusterv1.Machine
	native        *infrav1.OpenStackMachine
	template      *infrav1.OpenStackMachineTemplate
}

func newRegionalMachineFixture() regionalMachineFixture {
	f := regionalMachineFixture{
		cluster: &clusterv1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Namespace: "regions", Name: "workload", UID: "cluster-uid"},
			Spec: clusterv1.ClusterSpec{InfrastructureRef: clusterv1.ContractVersionedObjectReference{
				APIGroup: "infrastructure.cluster.x-k8s.io", Kind: "CompositeCluster", Name: "paris",
			}},
		},
		machine: &clusterv1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: "regions", Name: "worker", UID: "machine-uid", Labels: map[string]string{clusterv1.ClusterNameLabel: "workload"}},
			Spec: clusterv1.MachineSpec{
				ClusterName:       "workload",
				InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: infrav1.GroupName, Kind: "OpenStackMachine", Name: "native-worker"},
				Bootstrap:         clusterv1.Bootstrap{DataSecretName: ptr.To("bootstrap")},
				FailureDomain:     "zone-warsaw",
			},
		},
		native: &infrav1.OpenStackMachine{
			TypeMeta:   metav1.TypeMeta{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine"},
			ObjectMeta: metav1.ObjectMeta{Namespace: "regions", Name: "native-worker", UID: "native-uid", Finalizers: []string{infrav1.MachineFinalizer}},
			Spec:       infrav1.OpenStackMachineSpec{OpenStackClusterRef: &infrav1.OpenStackClusterReference{Name: "warsaw"}, Tags: []string{"machine"}},
		},
		template: &infrav1.OpenStackMachineTemplate{
			ObjectMeta: metav1.ObjectMeta{Namespace: "regions", Name: "workers", UID: "template-uid"},
			Spec: infrav1.OpenStackMachineTemplateSpec{Template: infrav1.OpenStackMachineTemplateResource{Spec: infrav1.OpenStackMachineSpec{
				OpenStackClusterRef: &infrav1.OpenStackClusterReference{Name: "warsaw"},
				Flavor:              infrav1.FlavorParam{ID: ptr.To("regional-flavor")},
				Image:               infrav1.ImageParam{ID: ptr.To("regional-image")},
			}}},
		},
	}
	owner := metav1.OwnerReference{APIVersion: clusterv1.GroupVersion.String(), Kind: "Cluster", Name: f.cluster.Name, UID: f.cluster.UID}
	f.native.OwnerReferences = []metav1.OwnerReference{{APIVersion: clusterv1.GroupVersion.String(), Kind: "Machine", Name: f.machine.Name, UID: f.machine.UID}}
	f.template.OwnerReferences = []metav1.OwnerReference{owner}
	contextFor := func(name string) *infrav1.OpenStackCluster {
		return &infrav1.OpenStackCluster{
			ObjectMeta: metav1.ObjectMeta{Namespace: f.cluster.Namespace, Name: name, UID: "context-" + f.cluster.UID, OwnerReferences: []metav1.OwnerReference{owner}},
			Spec: infrav1.OpenStackClusterSpec{
				IdentityRef:           infrav1.OpenStackIdentityReference{Type: "Secret", Name: name + "-creds", CloudName: "cloud", Region: name},
				ManagedSecurityGroups: &infrav1.ManagedSecurityGroups{},
				PrimarySubnet:         &infrav1.SubnetParam{ID: ptr.To(name + "-subnet")},
				Tags:                  []string{name},
				APIServer:             &infrav1.APIServer{EnableFloatingIP: ptr.To(false)},
				ControlPlaneEndpoint:  &clusterv1.APIEndpoint{Host: "api.example.test", Port: 6443},
			},
			Status: infrav1.OpenStackClusterStatus{
				Initialization:      &infrav1.ClusterInitialization{Provisioned: true},
				Network:             &infrav1.NetworkStatusWithSubnets{NetworkStatus: infrav1.NetworkStatus{ID: name + "-network"}},
				WorkerSecurityGroup: &infrav1.SecurityGroupStatus{ID: name + "-sg"},
			},
		}
	}
	f.paris, f.warsaw = contextFor("paris"), contextFor("warsaw")
	// These fixtures represent initialized resources. Tests of pause transitions
	// explicitly clear this condition before reconciling.
	for _, object := range []conditions.Setter{f.native, f.template, f.paris, f.warsaw} {
		conditions.Set(object, metav1.Condition{Type: clusterv1.PausedCondition, Status: metav1.ConditionFalse, Reason: clusterv1.NotPausedReason})
	}
	return f
}

func regionalMachineClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, clusterv1.AddToScheme, infrav1.AddToScheme, infrav1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithIndex(&infrav1.OpenStackMachine{}, regionalMachineContextIndex, regionalMachineContextKeys).
		WithIndex(&infrav1.OpenStackMachineTemplate{}, regionalTemplateContextIndex, regionalTemplateContextKeys).
		WithIndex(&infrav1.OpenStackMachineTemplate{}, regionalTemplateOwnerIndex, regionalTemplateOwnerKeys).
		WithStatusSubresource(&infrav1.OpenStackMachine{}, &infrav1.OpenStackMachineTemplate{}, &infrav1.OpenStackCluster{}, &infrav1alpha1.OpenStackServer{}).Build()
}

func (f regionalMachineFixture) objects() []client.Object {
	return []client.Object{f.cluster, f.paris, f.warsaw, f.machine, f.native, f.template}
}

type regionalRecordingFactory struct {
	scope.Factory
	calls    int
	identity *infrav1.OpenStackIdentityReference
	err      error
}

func (f *regionalRecordingFactory) NewClientScopeFromObject(ctx context.Context, cl client.Client, ca []byte, log logr.Logger, objects ...infrav1.IdentityRefProvider) (scope.Scope, error) {
	f.calls++
	for _, o := range objects {
		if ns, ref := o.GetIdentityRef(); ns != nil || ref != nil {
			if ref != nil {
				f.identity = ref.DeepCopy()
			}
			break
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	return f.Factory.NewClientScopeFromObject(ctx, cl, ca, log, objects...)
}

func TestRegionalMachineAndTemplatePauseConditions(t *testing.T) {
	for _, kind := range []string{"machine", "template"} {
		for _, scenario := range []string{"initial", "source-paused", "owner-paused", "legacy-reason"} {
			t.Run(kind+"/"+scenario, func(t *testing.T) {
				f := newRegionalMachineFixture()
				f.native.Status.Conditions = nil
				f.template.Status.Conditions = nil
				var object client.Object = f.native
				if kind == "template" {
					object = f.template
				}
				switch scenario {
				case "source-paused":
					object.SetAnnotations(map[string]string{clusterv1.PausedAnnotation: ""})
				case "owner-paused":
					f.cluster.Spec.Paused = ptr.To(true)
				case "legacy-reason":
					conditions.Set(object.(conditions.Setter), metav1.Condition{Type: clusterv1.ReadyCondition, Status: metav1.ConditionTrue})
				}
				cl := regionalMachineClient(t, f.objects()...)
				factory := &regionalRecordingFactory{err: errors.New("must not create a cloud scope before pause handling")}
				reconcile := (&OpenStackMachineReconciler{Client: cl, APIReader: cl, ScopeFactory: factory}).Reconcile
				if kind == "template" {
					reconcile = (&OpenStackMachineTemplateReconciler{Client: cl, APIReader: cl, ScopeFactory: factory}).Reconcile
				}
				result, err := reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(object)})
				if err != nil || factory.calls != 0 {
					t.Fatalf("pause handling must precede cloud authentication: result=%+v err=%v calls=%d", result, err, factory.calls)
				}
				if err := cl.Get(t.Context(), client.ObjectKeyFromObject(object), object); err != nil {
					t.Fatal(err)
				}
				if scenario == "legacy-reason" {
					condition := conditions.Get(object.(conditions.Getter), clusterv1.ReadyCondition)
					if condition == nil || condition.Reason != infrav1.ReadyConditionReason || result.RequeueAfter <= 0 {
						t.Fatalf("legacy condition must be repaired and requeued before pause handling: condition=%+v result=%+v", condition, result)
					}
					return
				}
				condition := conditions.Get(object.(conditions.Getter), clusterv1.PausedCondition)
				wantStatus, wantReason := metav1.ConditionTrue, clusterv1.PausedReason
				if scenario == "initial" {
					wantStatus, wantReason = metav1.ConditionFalse, clusterv1.NotPausedReason
					if result.RequeueAfter <= 0 {
						t.Fatal("pause-condition initialization must requeue")
					}
				}
				if condition == nil || condition.Status != wantStatus || condition.Reason != wantReason {
					t.Fatalf("pause condition was not persisted: %+v", condition)
				}
			})
		}
	}
}

func TestRegionalMachineSelectedDefaults(t *testing.T) {
	for _, selection := range []string{"warsaw", "paris", "legacy"} {
		t.Run(selection, func(t *testing.T) {
			f := newRegionalMachineFixture()
			selected := f.warsaw
			if selection == "paris" {
				f.native.Spec.OpenStackClusterRef.Name = "paris"
				selected = f.paris
			}
			if selection == "legacy" {
				f.native.Spec.OpenStackClusterRef = nil
				selected = f.paris
			}
			cl := regionalMachineClient(t, f.objects()...)
			factory := &regionalRecordingFactory{Factory: scope.NewMockScopeFactory(gomock.NewController(t), "project")}
			r := &OpenStackMachineReconciler{Client: cl, ScopeFactory: factory}
			_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
			if err != nil {
				t.Fatal(err)
			}
			server := &infrav1alpha1.OpenStackServer{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), server); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(factory.identity, &selected.Spec.IdentityRef) || !reflect.DeepEqual(server.Spec.IdentityRef, selected.Spec.IdentityRef) {
				t.Errorf("scope/server identity must select %s, got scope=%v server=%v", selected.Name, factory.identity, server.Spec.IdentityRef)
			}
			port := server.Spec.Ports[0]
			if ptr.Deref(port.Network.ID, "") != selected.Status.Network.ID || ptr.Deref(port.FixedIPs[0].Subnet.ID, "") != *selected.Spec.PrimarySubnet.ID || ptr.Deref(port.SecurityGroups[0].ID, "") != selected.Status.WorkerSecurityGroup.ID {
				t.Errorf("network, subnet and per-port SG must all come from %s: %+v", selected.Name, port)
			}
			if !reflect.DeepEqual(server.Spec.Tags, []string{"machine", selected.Name}) {
				t.Errorf("wrong tags: %v", server.Spec.Tags)
			}
			if server.Labels[clusterv1.ClusterNameLabel] != f.cluster.Name {
				t.Errorf("server lost actual CAPI cluster membership: %v", server.Labels)
			}
			if server.Spec.UserDataRef.Name != "bootstrap" || ptr.Deref(server.Spec.AvailabilityZone, "") != f.machine.Spec.FailureDomain {
				t.Errorf("bootstrap/failureDomain changed")
			}
			stored := &infrav1.OpenStackMachine{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), stored); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(stored.Spec, f.native.Spec) {
				t.Error("defaulting mutated immutable Machine spec")
			}
		})
	}
}

func TestRegionalMachineSelectedFailureDomainSubnet(t *testing.T) {
	for _, selection := range []string{"warsaw", "paris", "legacy", "missing-selected-mapping"} {
		t.Run(selection, func(t *testing.T) {
			f := newRegionalMachineFixture()
			f.machine.Spec.FailureDomain = "shared-zone"
			for _, context := range []*infrav1.OpenStackCluster{f.paris, f.warsaw} {
				context.Spec.FailureDomainSubnets = []infrav1.FailureDomainSubnet{{
					FailureDomain: f.machine.Spec.FailureDomain,
					Subnet:        infrav1.SubnetParam{ID: ptr.To(context.Name + "-mapped-subnet")},
				}}
			}
			selected := f.warsaw
			switch selection {
			case "paris":
				f.native.Spec.OpenStackClusterRef.Name = f.paris.Name
				selected = f.paris
			case "legacy":
				f.native.Spec.OpenStackClusterRef = nil
				selected = f.paris
			case "missing-selected-mapping":
				// The canonical mapping exists, but cannot repair a missing
				// mapping in the explicitly selected regional context.
				f.warsaw.Spec.FailureDomainSubnets[0].FailureDomain = "other-zone"
			}
			f.native.Spec.RootVolume = &infrav1.RootVolume{
				SizeGiB: 20,
				BlockDeviceVolume: infrav1.BlockDeviceVolume{
					Metadata: []infrav1.VolumeMetadata{{Key: "context", Value: selection}},
				},
			}
			originalSpec := f.native.Spec.DeepCopy()
			cl := regionalMachineClient(t, f.objects()...)
			factory := &regionalRecordingFactory{Factory: scope.NewMockScopeFactory(gomock.NewController(t), "project")}
			r := &OpenStackMachineReconciler{Client: cl, ScopeFactory: factory}
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
			server := &infrav1alpha1.OpenStackServer{}
			getErr := cl.Get(t.Context(), client.ObjectKeyFromObject(f.native), server)
			if selection == "missing-selected-mapping" {
				if err == nil || !apierrors.IsNotFound(getErr) {
					t.Fatalf("missing selected mapping must block server creation without canonical fallback: reconcile=%v get=%v", err, getErr)
				}
				return
			}
			if err != nil || getErr != nil {
				t.Fatalf("reconcile=%v get server=%v", err, getErr)
			}
			if len(server.Spec.Ports) != 1 || server.Spec.Ports[0].Network == nil ||
				len(server.Spec.Ports[0].FixedIPs) != 1 || server.Spec.Ports[0].FixedIPs[0].Subnet == nil {
				t.Fatalf("selected context must supply one mapped port: %+v", server.Spec.Ports)
			}
			port := server.Spec.Ports[0]
			if ptr.Deref(port.Network.ID, "") != selected.Status.Network.ID ||
				ptr.Deref(port.FixedIPs[0].Subnet.ID, "") != selected.Name+"-mapped-subnet" {
				t.Fatalf("network and mapped subnet must come from selected %s: %+v", selected.Name, port)
			}
			if !reflect.DeepEqual(server.Spec.RootVolume, originalSpec.RootVolume) {
				t.Fatal("regional selection lost current native volume metadata")
			}
			stored := &infrav1.OpenStackMachine{}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(f.native), stored); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(stored.Spec, *originalSpec) {
				t.Fatal("regional subnet selection mutated immutable machine spec")
			}
		})
	}
}

func TestRegionalMachineRejectedSelection(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*regionalMachineFixture)
	}{
		{"missing", func(f *regionalMachineFixture) { f.native.Spec.OpenStackClusterRef.Name = "missing" }},
		{"empty", func(f *regionalMachineFixture) { f.native.Spec.OpenStackClusterRef.Name = "" }},
		{"foreign UID", func(f *regionalMachineFixture) { f.warsaw.OwnerReferences[0].UID = "old-cluster" }},
		{"foreign Machine owner", func(f *regionalMachineFixture) { f.native.OwnerReferences[0].UID = "old-machine" }},
		{"paused", func(f *regionalMachineFixture) {
			f.warsaw.Annotations = map[string]string{clusterv1.PausedAnnotation: ""}
		}},
		{"deleting", func(f *regionalMachineFixture) {
			now := metav1.Now()
			f.warsaw.DeletionTimestamp = &now
			f.warsaw.Finalizers = []string{infrav1.ClusterFinalizer}
		}},
		{"control plane", func(f *regionalMachineFixture) { f.machine.Labels[clusterv1.MachineControlPlaneLabel] = "" }},
		{"different identity", func(f *regionalMachineFixture) { f.native.Spec.IdentityRef = ptr.To(f.paris.Spec.IdentityRef) }},
		{"external target", func(f *regionalMachineFixture) {
			f.warsaw.Annotations = map[string]string{clusterv1.ManagedByAnnotation: "elsewhere"}
		}},
		{"unsafe shared identity", func(f *regionalMachineFixture) { f.warsaw.Spec.IdentityRef = f.paris.Spec.IdentityRef }},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newRegionalMachineFixture()
			test.mutate(&f)
			cl := regionalMachineClient(t, f.objects()...)
			factory := &regionalRecordingFactory{err: errors.New("cloud scope must not be reached")}
			r := &OpenStackMachineReconciler{Client: cl, ScopeFactory: factory}
			_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
			if factory.calls != 0 {
				t.Errorf("invalid target reached scope %d times", factory.calls)
			}
			stored := &infrav1.OpenStackMachine{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), stored); err != nil {
				t.Fatal(err)
			}
			for _, typ := range []string{clusterv1.ReadyCondition, infrav1.InstanceReadyCondition} {
				condition := conditions.Get(stored, typ)
				if condition == nil || condition.Status != metav1.ConditionFalse || condition.Message == "" {
					t.Errorf("selection failure must persist actionable %s: %+v", typ, condition)
				}
			}
			servers := &infrav1alpha1.OpenStackServerList{}
			if err := cl.List(context.Background(), servers); err != nil {
				t.Fatal(err)
			}
			if len(servers.Items) != 0 {
				t.Error("invalid selection provisioned a server")
			}
		})
	}
}

func TestRegionalMachineStatuslessDeleteWaitsForServer(t *testing.T) {
	f := newRegionalMachineFixture()
	f.warsaw.Status = infrav1.OpenStackClusterStatus{}
	server := &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", Finalizers: []string{"server-cleanup"}, OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}}, Spec: infrav1alpha1.OpenStackServerSpec{IdentityRef: f.warsaw.Spec.IdentityRef}}
	cl := regionalMachineClient(t, server)
	r := &OpenStackMachineReconciler{Client: cl}
	_, err := r.reconcileDelete(context.Background(), scope.NewWithLogger(nil, logr.Discard()), "regions-workload", f.warsaw, f.machine, f.native)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(f.native.Finalizers, infrav1.MachineFinalizer) {
		t.Error("statusless selected parent does not prove native server absence; retain Machine finalizer")
	}
	stored := &infrav1alpha1.OpenStackServer{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(server), stored); err != nil {
		t.Fatal(err)
	}
	if stored.DeletionTimestamp.IsZero() {
		t.Error("native server was not asked to delete")
	}
}

func TestRegionalTemplateSelectedCapacity(t *testing.T) {
	f := newRegionalMachineFixture()
	f.template.Generation = 1
	cl := regionalMachineClient(t, f.objects()...)
	mock := scope.NewMockScopeFactory(gomock.NewController(t), "project")
	mock.ComputeClient.EXPECT().GetFlavor("regional-flavor").Return(&flavors.Flavor{VCPUs: 4, RAM: 4096}, nil)
	mock.ImageClient.EXPECT().GetImage("regional-image").Return(&images.Image{Properties: map[string]interface{}{"os_type": "linux"}}, nil)
	factory := &regionalRecordingFactory{Factory: mock}
	r := &OpenStackMachineTemplateReconciler{Client: cl, ScopeFactory: factory}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.template)})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(factory.identity, &f.warsaw.Spec.IdentityRef) {
		t.Errorf("capacity/image lookup used wrong context: %v", factory.identity)
	}
	stored := &infrav1.OpenStackMachineTemplate{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.template), stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Capacity.Cpu().Value() != 4 || stored.Status.NodeInfo.OperatingSystem != "linux" {
		t.Errorf("capacity/image status was not reconciled: %+v", stored.Status)
	}
	if condition := conditions.Get(stored, clusterv1.PausedCondition); condition == nil || condition.ObservedGeneration != f.template.Generation {
		t.Errorf("pause observed generation was not persisted: %+v", condition)
	}
}

func TestRegionalTemplateRejectedSelection(t *testing.T) {
	f := newRegionalMachineFixture()
	f.template.Spec.Template.Spec.OpenStackClusterRef.Name = "missing"
	cl := regionalMachineClient(t, f.objects()...)
	factory := &regionalRecordingFactory{err: errors.New("must not reach scope")}
	r := &OpenStackMachineTemplateReconciler{Client: cl, ScopeFactory: factory}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.template)})
	if !apierrors.IsNotFound(err) {
		t.Errorf("selection error must preserve API error identity, got %v", err)
	}
	if factory.calls != 0 {
		t.Error("template fell back to canonical context")
	}
	stored := &infrav1.OpenStackMachineTemplate{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.template), stored); err != nil {
		t.Fatal(err)
	}
	condition := conditions.Get(stored, clusterv1.ReadyCondition)
	if condition == nil || condition.Status != metav1.ConditionFalse || !strings.Contains(condition.Message, "missing") {
		t.Errorf("missing actionable selection condition: %+v", condition)
	}
}

func TestRegionalTemplateAAPContextIsolation(t *testing.T) {
	for _, test := range []struct {
		name       string
		mutate     func(*regionalMachineFixture, *clusterv1.MachineSet, *infrav1alpha1.OpenStackServer)
		wantUpdate bool
	}{
		{"selected child", func(_ *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {}, true},
		{"noncanonical control plane child", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.machine.Labels[clusterv1.MachineControlPlaneLabel] = ""
		}, false},
		{"different child context", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.native.Spec.OpenStackClusterRef.Name = "paris"
		}, false},
		{"legacy child", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.native.Spec.OpenStackClusterRef = nil
		}, false},
		{"different child identity", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.native.Spec.IdentityRef = ptr.To(f.paris.Spec.IdentityRef)
		}, false},
		{"different server snapshot", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, server *infrav1alpha1.OpenStackServer) {
			server.Spec.IdentityRef = f.paris.Spec.IdentityRef
		}, false},
		{"foreign server UID", func(_ *regionalMachineFixture, _ *clusterv1.MachineSet, server *infrav1alpha1.OpenStackServer) {
			server.OwnerReferences[0].UID = "old-native"
		}, false},
		{"foreign MachineSet UID", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.machine.OwnerReferences[0].UID = "old-ms"
		}, false},
		{"foreign CAPI membership", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.machine.Spec.ClusterName = "other-cluster"
		}, false},
		{"external child", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.native.Annotations = map[string]string{clusterv1.ManagedByAnnotation: "other"}
		}, false},
		{"paused child", func(f *regionalMachineFixture, _ *clusterv1.MachineSet, _ *infrav1alpha1.OpenStackServer) {
			f.native.Annotations = map[string]string{clusterv1.PausedAnnotation: ""}
		}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newRegionalMachineFixture()
			f.template.Spec.Template.Spec.Ports = []infrav1.PortOpts{{ResolvedPortSpecFields: infrav1.ResolvedPortSpecFields{AllowedAddressPairs: []infrav1.AddressPair{{IPAddress: "192.0.2.5"}}}}}
			ms := &clusterv1.MachineSet{ObjectMeta: metav1.ObjectMeta{Namespace: f.cluster.Namespace, Name: "workers-ms", UID: "ms-uid", Labels: map[string]string{clusterv1.ClusterNameLabel: f.cluster.Name}}, Spec: clusterv1.MachineSetSpec{ClusterName: f.cluster.Name, Template: clusterv1.MachineTemplateSpec{Spec: clusterv1.MachineSpec{InfrastructureRef: clusterv1.ContractVersionedObjectReference{APIGroup: infrav1.GroupName, Kind: "OpenStackMachineTemplate", Name: f.template.Name}}}}}
			f.machine.OwnerReferences = []metav1.OwnerReference{{APIVersion: clusterv1.GroupVersion.String(), Kind: "MachineSet", Name: ms.Name, UID: ms.UID}}
			server := &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}}, Spec: infrav1alpha1.OpenStackServerSpec{IdentityRef: f.warsaw.Spec.IdentityRef}, Status: infrav1alpha1.OpenStackServerStatus{Resources: &infrav1alpha1.ServerResources{Ports: []infrav1.PortStatus{{ID: "warsaw-port"}}}}}
			test.mutate(&f, ms, server)
			cl := regionalMachineClient(t, append(f.objects(), ms, server)...)
			mock := scope.NewMockScopeFactory(gomock.NewController(t), "project")
			updates := 0
			mock.NetworkClient.EXPECT().UpdatePort("warsaw-port", gomock.Any()).Do(func(_, _ any) { updates++ }).Return(nil, nil).AnyTimes()
			r := &OpenStackMachineTemplateReconciler{Client: cl}
			_ = r.reconcileAllowedAddressPairs(context.Background(), scope.NewWithLogger(mock, logr.Discard()), f.cluster.Name, f.template)
			want := 0
			if test.wantUpdate {
				want = 1
			}
			if updates != want {
				t.Errorf("cross-context AAP update count = %d, want %d", updates, want)
			}
			stored := &infrav1.OpenStackMachine{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), stored); err != nil {
				t.Fatal(err)
			}
			if !test.wantUpdate && stored.Annotations[annotationAllowedAddressPairs] != "" {
				t.Error("unsafe AAP target was marked applied")
			}
		})
	}
}

func TestRegionalMachineUsesDirectOwnershipAndSnapshots(t *testing.T) {
	f := newRegionalMachineFixture()
	cached := regionalMachineClient(t, f.objects()...)
	directWarsaw := f.warsaw.DeepCopy()
	directWarsaw.OwnerReferences[0].UID = "recreated-cluster"
	direct := regionalMachineClient(t, f.cluster, f.paris, directWarsaw, f.machine, f.native)
	factory := &regionalRecordingFactory{err: errors.New("must not reach scope")}
	r := &OpenStackMachineReconciler{Client: cached, APIReader: direct, ScopeFactory: factory}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
	if err == nil || factory.calls != 0 {
		t.Errorf("stale cached parent authorized scope: err=%v calls=%d", err, factory.calls)
	}
}

func TestRegionalMachineExistingServerSnapshot(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unchanged snapshot", true: "identity change"}[changed], func(t *testing.T) {
			f := newRegionalMachineFixture()
			server := &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}}, Spec: infrav1alpha1.OpenStackServerSpec{IdentityRef: f.warsaw.Spec.IdentityRef, Ports: []infrav1.PortOpts{{Network: &infrav1.NetworkParam{ID: ptr.To("original-network")}}}}}
			original := server.DeepCopy()
			if changed {
				f.warsaw.Spec.IdentityRef.Region = "changed-region"
			}
			cl := regionalMachineClient(t, append(f.objects(), server)...)
			factory := &regionalRecordingFactory{Factory: scope.NewMockScopeFactory(gomock.NewController(t), "project")}
			r := &OpenStackMachineReconciler{Client: cl, APIReader: cl, ScopeFactory: factory}
			_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
			if changed && (err == nil || factory.calls != 0) {
				t.Errorf("changed parent retargeted the existing snapshot: %v, calls=%d", err, factory.calls)
			}
			if !changed && err != nil {
				t.Fatal(err)
			}
			stored := &infrav1alpha1.OpenStackServer{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(server), stored); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(stored.Spec, original.Spec) {
				t.Error("existing server snapshot was retargeted")
			}
		})
	}
}

func TestRegionalMachineParentMapping(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		t.Run(map[bool]string{false: "ready target", true: "deleting target"}[deleting], func(t *testing.T) {
			f := newRegionalMachineFixture()
			canonicalMachine := f.machine.DeepCopy()
			canonicalMachine.Name = "canonical-worker"
			canonicalMachine.UID = "canonical-machine-uid"
			canonicalMachine.Spec.InfrastructureRef.Name = "canonical-native"
			canonicalNative := f.native.DeepCopy()
			canonicalNative.Name = "canonical-native"
			canonicalNative.Spec.OpenStackClusterRef = nil
			canonicalNative.OwnerReferences[0].Name = canonicalMachine.Name
			canonicalNative.OwnerReferences[0].UID = canonicalMachine.UID
			if deleting {
				now := metav1.Now()
				f.warsaw.DeletionTimestamp = &now
				f.warsaw.Finalizers = []string{infrav1.ClusterFinalizer}
			}
			cl := regionalMachineClient(t, append(f.objects(), canonicalMachine, canonicalNative)...)
			r := &OpenStackMachineReconciler{Client: cl}
			requests := r.OpenStackClusterToOpenStackMachines(context.Background())(context.Background(), f.warsaw)
			if len(requests) != 1 || requests[0].NamespacedName != client.ObjectKeyFromObject(f.native) {
				t.Errorf("Warsaw event must enqueue only selected native worker, including deletion: %v", requests)
			}
		})
	}
}

type regionalFailureReader struct {
	client.Reader
	cause error
}

func (r regionalFailureReader) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if _, ok := object.(*infrav1.OpenStackCluster); ok && key.Name == "warsaw" {
		return r.cause
	}
	return r.Reader.Get(ctx, key, object, options...)
}

func TestRegionalMachineAndTemplateSafeReadErrors(t *testing.T) {
	for _, template := range []bool{false, true} {
		t.Run(map[bool]string{false: "machine", true: "template"}[template], func(t *testing.T) {
			f := newRegionalMachineFixture()
			cl := regionalMachineClient(t, f.objects()...)
			cause := errors.New("private native payload and secret marker")
			reader := regionalFailureReader{Reader: cl, cause: cause}
			factory := &regionalRecordingFactory{err: errors.New("must not reach scope")}
			var err error
			var condition *metav1.Condition
			if template {
				r := &OpenStackMachineTemplateReconciler{Client: cl, APIReader: reader, ScopeFactory: factory}
				_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.template)})
				stored := &infrav1.OpenStackMachineTemplate{}
				if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.template), stored); err != nil {
					t.Fatal(err)
				}
				condition = conditions.Get(stored, clusterv1.ReadyCondition)
			} else {
				r := &OpenStackMachineReconciler{Client: cl, APIReader: reader, ScopeFactory: factory}
				_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
				stored := &infrav1.OpenStackMachine{}
				if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), stored); err != nil {
					t.Fatal(err)
				}
				condition = conditions.Get(stored, clusterv1.ReadyCondition)
			}
			if !errors.Is(err, cause) || factory.calls != 0 {
				t.Errorf("unreadable selection did not preserve error identity/fail closed: %v calls=%d", err, factory.calls)
			}
			if condition == nil || !strings.Contains(condition.Message, "warsaw") || strings.Contains(condition.Message, "private native") || len(condition.Message) > 512 {
				t.Errorf("unsafe or unactionable diagnostic: %+v", condition)
			}
			if err != nil && strings.Contains(err.Error(), "private native") {
				t.Error("returned diagnostic exposed native error payload")
			}
		})
	}
}

func TestRegionalMachineIdentityPrecedenceAndProviderID(t *testing.T) {
	for _, selection := range []string{"explicit inherited", "explicit identical override", "legacy whole override"} {
		t.Run(selection, func(t *testing.T) {
			f := newRegionalMachineFixture()
			wantIdentity := f.warsaw.Spec.IdentityRef
			wantRegion := ""
			if selection == "explicit identical override" {
				f.native.Spec.IdentityRef = ptr.To(f.warsaw.Spec.IdentityRef)
				f.native.Spec.IdentityRef.Type = ""
				wantIdentity = *f.native.Spec.IdentityRef
				wantRegion = wantIdentity.Region
			}
			if selection == "legacy whole override" {
				f.native.Spec.OpenStackClusterRef = nil
				f.native.Spec.IdentityRef = &infrav1.OpenStackIdentityReference{Name: "independent", CloudName: "other"}
				wantIdentity = *f.native.Spec.IdentityRef
			}
			cl := regionalMachineClient(t, f.objects()...)
			r := &OpenStackMachineReconciler{Client: cl, ScopeFactory: scope.NewMockScopeFactory(gomock.NewController(t), "project")}
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)}); err != nil {
				t.Fatal(err)
			}
			server := &infrav1alpha1.OpenStackServer{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), server); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(server.Spec.IdentityRef, wantIdentity) {
				t.Errorf("whole identity reference was merged/replaced: %v", server.Spec.IdentityRef)
			}
			server.Status.InstanceState = ptr.To(infrav1.InstanceStateActive)
			server.Status.InstanceID = ptr.To("instance-id")
			r.reconcileMachineState(scope.NewWithLogger(nil, logr.Discard()), f.native, f.machine, server)
			if ptr.Deref(f.native.Spec.ProviderID, "") != "openstack://"+wantRegion+"/instance-id" {
				t.Errorf("documented providerID format changed: %v", f.native.Spec.ProviderID)
			}
		})
	}
}

func TestRegionalTemplateParentAndOwnerMappings(t *testing.T) {
	f := newRegionalMachineFixture()
	canonical := f.template.DeepCopy()
	canonical.Name = "canonical-workers"
	canonical.Spec.Template.Spec.OpenStackClusterRef = nil
	outside := f.template.DeepCopy()
	outside.Name = "outside-filter"
	outside.Labels = map[string]string{clusterv1.WatchLabel: "other"}
	paused := f.template.DeepCopy()
	paused.Name = "paused"
	paused.Annotations = map[string]string{clusterv1.PausedAnnotation: ""}
	external := f.template.DeepCopy()
	external.Name = "external"
	external.Annotations = map[string]string{clusterv1.ManagedByAnnotation: "other"}
	f.template.Labels = map[string]string{clusterv1.WatchLabel: "regional"}
	canonical.Labels = f.template.Labels
	cl := regionalMachineClient(t, append(f.objects(), canonical, outside, paused, external)...)
	r := &OpenStackMachineTemplateReconciler{Client: cl, WatchFilterValue: "regional"}
	f.warsaw.Labels = f.template.Labels
	requests := r.OpenStackClusterToOpenStackMachineTemplates(context.Background(), f.warsaw)
	if len(requests) != 1 || requests[0].NamespacedName != client.ObjectKeyFromObject(f.template) {
		t.Errorf("regional template map crossed contexts/filter/paused/external targets: %v", requests)
	}
	requests = r.ClusterToOpenStackMachineTemplates(context.Background(), f.cluster)
	if len(requests) != 2 {
		t.Errorf("owner unpause must wake both managed contexts only: %v", requests)
	}
	f.cluster.Spec.Paused = ptr.To(true)
	if requests := r.ClusterToOpenStackMachineTemplates(context.Background(), f.cluster); len(requests) != 0 {
		t.Errorf("paused owner mapped templates: %v", requests)
	}
}

func TestRegionalMachineCleanupRetainsDeletingParentAndDirectServer(t *testing.T) {
	f := newRegionalMachineFixture()
	now := metav1.Now()
	f.warsaw.DeletionTimestamp = &now
	f.warsaw.Finalizers = []string{infrav1.ClusterFinalizer}
	f.warsaw.Status = infrav1.OpenStackClusterStatus{}
	f.native.DeletionTimestamp = &now
	server := &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", Finalizers: []string{"cloud-cleanup"}, OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}}, Spec: infrav1alpha1.OpenStackServerSpec{IdentityRef: f.warsaw.Spec.IdentityRef}}
	cl := regionalMachineClient(t, append(f.objects(), server)...)
	// A stale cache says the server is absent. The live read must keep protection.
	cached := regionalMachineClient(t, f.objects()...)
	r := &OpenStackMachineReconciler{Client: cl, APIReader: cl, ScopeFactory: scope.NewMockScopeFactory(gomock.NewController(t), "project")}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)}); err != nil {
		t.Fatal(err)
	}
	stored := &infrav1.OpenStackMachine{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), stored); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(stored.Finalizers, infrav1.MachineFinalizer) {
		t.Error("parent/credentials released before live server absence")
	}
	r.Client = cached
	if _, err := r.reconcileDelete(context.Background(), scope.NewWithLogger(nil, logr.Discard()), "regions-workload", f.warsaw, f.machine, stored); err == nil && !slices.Contains(stored.Finalizers, infrav1.MachineFinalizer) {
		t.Error("cached server absence removed protection despite direct evidence")
	}
	live := &infrav1alpha1.OpenStackServer{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(server), live); err != nil {
		t.Fatal(err)
	}
	if live.DeletionTimestamp.IsZero() {
		t.Error("deleting selected parent blocked server teardown")
	}
}

func TestRegionalMachineDeleteRejectsRetargetedSnapshot(t *testing.T) {
	f := newRegionalMachineFixture()
	server := &infrav1alpha1.OpenStackServer{ObjectMeta: metav1.ObjectMeta{Namespace: f.native.Namespace, Name: f.native.Name, UID: "server-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: infrav1.SchemeGroupVersion.String(), Kind: "OpenStackMachine", Name: f.native.Name, UID: f.native.UID}}}, Spec: infrav1alpha1.OpenStackServerSpec{IdentityRef: f.paris.Spec.IdentityRef}, Status: infrav1alpha1.OpenStackServerStatus{InstanceID: ptr.To("original-instance")}}
	cl := regionalMachineClient(t, server)
	mock := scope.NewMockScopeFactory(gomock.NewController(t), "project")
	// No compute call is authorized with the new selected region, even in the
	// deletion helper: the immutable server snapshot uses different credentials.
	r := &OpenStackMachineReconciler{Client: cl, APIReader: cl}
	_, err := r.reconcileDelete(context.Background(), scope.NewWithLogger(mock, logr.Discard()), "regions-workload", f.warsaw, f.machine, f.native)
	if !errors.Is(err, errRegionalMachineContext) {
		t.Errorf("snapshot mismatch must block teardown before cloud calls: %v", err)
	}
	if !slices.Contains(f.native.Finalizers, infrav1.MachineFinalizer) {
		t.Error("unsafe cleanup removed protection")
	}
}

func TestRegionalTemplateContextBoundaries(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*regionalMachineFixture)
	}{
		{"paused target", func(f *regionalMachineFixture) {
			f.warsaw.Annotations = map[string]string{clusterv1.PausedAnnotation: ""}
		}},
		{"foreign target", func(f *regionalMachineFixture) { f.warsaw.OwnerReferences[0].UID = "previous-cluster" }},
		{"foreign template owner", func(f *regionalMachineFixture) { f.template.OwnerReferences[0].UID = "previous-cluster" }},
		{"deleting target", func(f *regionalMachineFixture) {
			now := metav1.Now()
			f.warsaw.DeletionTimestamp = &now
			f.warsaw.Finalizers = []string{infrav1.ClusterFinalizer}
		}},
		{"identity override", func(f *regionalMachineFixture) {
			f.template.Spec.Template.Spec.IdentityRef = ptr.To(f.paris.Spec.IdentityRef)
		}},
		{"external target", func(f *regionalMachineFixture) {
			f.warsaw.Annotations = map[string]string{clusterv1.ManagedByAnnotation: "other"}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newRegionalMachineFixture()
			test.mutate(&f)
			cl := regionalMachineClient(t, f.objects()...)
			factory := &regionalRecordingFactory{err: errors.New("must not reach scope")}
			r := &OpenStackMachineTemplateReconciler{Client: cl, APIReader: cl, ScopeFactory: factory}
			_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.template)})
			if factory.calls != 0 {
				t.Error("invalid template selection reached cloud scope")
			}
			stored := &infrav1.OpenStackMachineTemplate{}
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.template), stored); err != nil {
				t.Fatal(err)
			}
			if !conditions.IsFalse(stored, clusterv1.ReadyCondition) {
				t.Error("template selection failure lost condition")
			}
		})
	}
}

func TestRegionalMachineAndTemplateTargetWatchFilter(t *testing.T) {
	f := newRegionalMachineFixture()
	f.native.Labels = map[string]string{clusterv1.WatchLabel: "regional"}
	f.template.Labels = f.native.Labels
	f.warsaw.Labels = map[string]string{clusterv1.WatchLabel: "other"}
	cl := regionalMachineClient(t, f.objects()...)
	factory := &regionalRecordingFactory{err: errors.New("must not reach scope")}
	r := &OpenStackMachineReconciler{Client: cl, ScopeFactory: factory, WatchFilterValue: "regional"}
	tpl := &OpenStackMachineTemplateReconciler{Client: cl, ScopeFactory: factory, WatchFilterValue: "regional"}
	_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)})
	_, _ = tpl.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.template)})
	if factory.calls != 0 {
		t.Error("parent selection crossed the watch filter boundary")
	}
	if requests := r.OpenStackClusterToOpenStackMachines(context.Background())(context.Background(), f.warsaw); len(requests) != 0 {
		t.Errorf("wrong-filter parent mapped Machines: %v", requests)
	}
	if requests := tpl.OpenStackClusterToOpenStackMachineTemplates(context.Background(), f.warsaw); len(requests) != 0 {
		t.Errorf("wrong-filter parent mapped templates: %v", requests)
	}
	// Owner events also must not enqueue a native target excluded by its labels.
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), f.native); err != nil {
		t.Fatal(err)
	}
	f.native.Labels[clusterv1.WatchLabel] = "other"
	if err := cl.Update(context.Background(), f.native); err != nil {
		t.Fatal(err)
	}
	if requests := r.requeueOpenStackMachinesForUnpausedCluster(context.Background())(context.Background(), f.cluster); len(requests) != 0 {
		t.Errorf("owner event crossed native target filter: %v", requests)
	}
}

type regionalStaleNativeClient struct {
	client.Client
	cached *infrav1.OpenStackMachine
}

func (c regionalStaleNativeClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if native, ok := object.(*infrav1.OpenStackMachine); ok && key == client.ObjectKeyFromObject(c.cached) {
		c.cached.DeepCopyInto(native)
		return nil
	}
	return c.Client.Get(ctx, key, object, options...)
}

func TestRegionalMachineRecreatedSourceUsesLiveUIDAndContext(t *testing.T) {
	f := newRegionalMachineFixture()
	f.native.ResourceVersion = "999"
	live := f.native.DeepCopy()
	live.UID = "recreated-native"
	live.Spec.OpenStackClusterRef.Name = "paris"
	cl := regionalMachineClient(t, f.cluster, f.paris, f.warsaw, f.machine, live)
	r := &OpenStackMachineReconciler{Client: regionalStaleNativeClient{Client: cl, cached: f.native}, APIReader: cl, ScopeFactory: scope.NewMockScopeFactory(gomock.NewController(t), "project")}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.native)}); err != nil {
		t.Fatal(err)
	}
	server := &infrav1alpha1.OpenStackServer{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(f.native), server); err != nil {
		t.Fatal(err)
	}
	if !regionalServerOwnedBy(server, live) || !reflect.DeepEqual(server.Spec.IdentityRef, f.paris.Spec.IdentityRef) {
		t.Errorf("cached deleted source authorized provisioning with its old UID/context: owners=%v liveUID=%s identity=%v", server.OwnerReferences, live.UID, server.Spec.IdentityRef)
	}
}
