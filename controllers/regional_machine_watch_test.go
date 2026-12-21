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
	"path/filepath"
	"testing"
	"time"

	"github.com/gophercloud/gophercloud/v2/openstack/compute/v2/flavors"
	"github.com/gophercloud/gophercloud/v2/openstack/image/v2/images"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ipamv1 "sigs.k8s.io/cluster-api/api/ipam/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	infrav1alpha1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1alpha1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
	"sigs.k8s.io/cluster-api-provider-openstack/pkg/scope"
	"sigs.k8s.io/cluster-api-provider-openstack/test/helpers/external"
)

// Exercise the actual manager registrations/indexes. Long error retry delays and
// a 5-second assertion deadline ensure parent events, not retry polling, wake the
// controllers. No cloud requests or workload cluster are used.
func TestRegionalMachineContextWatchLiveness(t *testing.T) {
	h := newRegionalWatchHarness(t)
	h.checkParentCreationAndStatus()
	h.checkSelectedParentPauseResume()
	h.checkOwnerPauseResume()
	h.checkSelectedParentDeletion()
}

type regionalWatchHarness struct {
	t       *testing.T
	ctx     context.Context
	client  client.Client
	cached  client.Client
	fixture regionalMachineFixture
}

func newRegionalWatchHarness(t *testing.T) *regionalWatchHarness {
	t.Helper()
	claimCRD := external.TestMachineCRD.DeepCopy()
	claimCRD.Name = "ipaddressclaims." + ipamv1.GroupVersion.Group
	claimCRD.Spec.Group = ipamv1.GroupVersion.Group
	claimCRD.Spec.Names = apiextensionsv1.CustomResourceDefinitionNames{Kind: "IPAddressClaim", Plural: "ipaddressclaims"}
	env := &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join("..", "config", "crd", "bases")},
		CRDs:              []*apiextensionsv1.CustomResourceDefinition{external.TestClusterCRD.DeepCopy(), external.TestMachineCRD.DeepCopy(), claimCRD},
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, clusterv1.AddToScheme, ipamv1.AddToScheme, infrav1.AddToScheme, infrav1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &regionalWatchHarness{t: t, ctx: ctx, client: cl, fixture: newRegionalMachineFixture()}
	h.createFixture()

	mock := scope.NewMockScopeFactory(gomock.NewController(t), "project")
	mock.ComputeClient.EXPECT().GetFlavor(flavorUUID).Return(&flavors.Flavor{VCPUs: 4, RAM: 4096}, nil).AnyTimes()
	mock.ImageClient.EXPECT().GetImage(imageUUID).Return(&images.Image{Properties: map[string]interface{}{"os_type": "linux"}}, nil).AnyTimes()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0"})
	if err != nil {
		t.Fatal(err)
	}
	machineReconciler := &OpenStackMachineReconciler{Client: mgr.GetClient(), ScopeFactory: mock, WatchFilterValue: "regional"}
	templateReconciler := &OpenStackMachineTemplateReconciler{Client: mgr.GetClient(), ScopeFactory: mock, WatchFilterValue: "regional"}
	options := func() controller.Options {
		return controller.Options{RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[ctrl.Request](time.Hour, time.Hour)}
	}
	if err := machineReconciler.SetupWithManager(ctx, mgr, options()); err != nil {
		t.Fatal(err)
	}
	if err := templateReconciler.SetupWithManager(ctx, mgr, options()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	h.cached = mgr.GetClient()
	return h
}

func (h *regionalWatchHarness) createFixture() {
	h.t.Helper()
	f := &h.fixture
	watchLabels := map[string]string{clusterv1.WatchLabel: "regional"}
	f.cluster.UID = ""
	f.cluster.Labels = watchLabels
	if err := h.client.Create(h.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: f.cluster.Namespace}}); err != nil {
		h.t.Fatal(err)
	}
	if err := h.client.Create(h.ctx, f.cluster); err != nil {
		h.t.Fatal(err)
	}
	for _, parent := range []*infrav1.OpenStackCluster{f.paris, f.warsaw} {
		parent.UID = ""
		parent.Labels = watchLabels
		parent.OwnerReferences[0].UID = f.cluster.UID
		parent.Spec.PrimarySubnet = &infrav1.SubnetParam{ID: ptr.To(subnetUUID)}
		parent.Status = infrav1.OpenStackClusterStatus{}
	}
	if err := h.client.Create(h.ctx, f.paris); err != nil {
		h.t.Fatal(err)
	}
	f.machine.UID = ""
	f.machine.Labels[clusterv1.WatchLabel] = "regional"
	f.machine.Spec.Bootstrap.DataSecretName = nil
	if err := h.client.Create(h.ctx, f.machine); err != nil {
		h.t.Fatal(err)
	}
	f.native.UID = ""
	f.native.Labels = watchLabels
	f.native.OwnerReferences[0].UID = f.machine.UID
	f.native.Spec.Flavor = infrav1.FlavorParam{ID: ptr.To(flavorUUID)}
	f.native.Spec.Image = infrav1.ImageParam{ID: ptr.To(imageUUID)}
	if err := h.client.Create(h.ctx, f.native); err != nil {
		h.t.Fatal(err)
	}
	f.template.UID = ""
	f.template.Labels = watchLabels
	f.template.OwnerReferences[0].UID = f.cluster.UID
	f.template.Spec.Template.Spec.Flavor = f.native.Spec.Flavor
	f.template.Spec.Template.Spec.Image = f.native.Spec.Image
	if err := h.client.Create(h.ctx, f.template); err != nil {
		h.t.Fatal(err)
	}
}

func (h *regionalWatchHarness) check(description string, condition func() bool) {
	h.t.Helper()
	if err := wait.PollUntilContextTimeout(h.ctx, 20*time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) { return condition(), nil }); err != nil {
		h.t.Fatalf("%s: %v", description, err)
	}
}

func (h *regionalWatchHarness) machineReason() string {
	object := &infrav1.OpenStackMachine{}
	if h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.native), object) != nil {
		return ""
	}
	if c := conditions.Get(object, infrav1.InstanceReadyCondition); c != nil {
		return c.Reason
	}
	return ""
}

func (h *regionalWatchHarness) templateReady() bool {
	object := &infrav1.OpenStackMachineTemplate{}
	return h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.template), object) == nil && conditions.IsTrue(object, clusterv1.ReadyCondition) && object.Status.Capacity.Cpu().Value() == 4
}

func (h *regionalWatchHarness) templateNotReady() bool {
	object := &infrav1.OpenStackMachineTemplate{}
	return h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.template), object) == nil && conditions.IsFalse(object, clusterv1.ReadyCondition)
}

func (h *regionalWatchHarness) checkParentCreationAndStatus() {
	h.t.Helper()
	h.check("missing explicit parent records failure", func() bool { return h.machineReason() == regionalMachineContextNotReadyReason })
	h.check("template missing parent records failure", h.templateNotReady)
	if err := h.client.Create(h.ctx, h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.check("regional parent creation wakes template without canonical readiness", h.templateReady)
	h.check("regional parent creation wakes machine", func() bool { return h.machineReason() == infrav1.WaitingForClusterInfrastructureReason })
	h.fixture.warsaw.Status.Initialization = &infrav1.ClusterInitialization{Provisioned: true}
	if err := h.client.Status().Update(h.ctx, h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.check("selected parent status wakes machine before its 15-second retry", func() bool { return h.machineReason() == infrav1.WaitingForBootstrapDataReason })
}

func (h *regionalWatchHarness) clearObservations() {
	h.t.Helper()
	// The live reconcilers can update status between this fixture's read and
	// write. Retry only conflicts, always clearing a freshly read object.
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.native), h.fixture.native); err != nil {
			return err
		}
		h.fixture.native.Status.Conditions = nil
		return h.client.Status().Update(h.ctx, h.fixture.native)
	}); err != nil {
		h.t.Fatal(err)
	}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.template), h.fixture.template); err != nil {
			return err
		}
		h.fixture.template.Status.Capacity = nil
		h.fixture.template.Status.Conditions = nil
		return h.client.Status().Update(h.ctx, h.fixture.template)
	}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *regionalWatchHarness) checkSelectedParentPauseResume() {
	h.t.Helper()
	// A selected native parent's pause boundary is independent of the CAPI
	// Cluster. Child events cannot provision through it; its unpause wakes both.
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.warsaw), h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.fixture.warsaw.Annotations = map[string]string{clusterv1.PausedAnnotation: ""}
	if err := h.client.Update(h.ctx, h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.clearObservations()
	h.check("selected parent's pause blocks machine", func() bool { return h.machineReason() == regionalMachineContextNotReadyReason })
	h.check("selected parent's pause blocks template", h.templateNotReady)
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.warsaw), h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	delete(h.fixture.warsaw.Annotations, clusterv1.PausedAnnotation)
	if err := h.client.Update(h.ctx, h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.check("selected parent unpause wakes template", h.templateReady)
	h.check("selected parent unpause wakes machine", func() bool { return h.machineReason() == infrav1.WaitingForBootstrapDataReason })
}

func (h *regionalWatchHarness) checkOwnerPauseResume() {
	h.t.Helper()
	// Pause the owner, clear observations, and prove only unpausing the owner
	// is enough to resume both selected-context controllers.
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.cluster), h.fixture.cluster); err != nil {
		h.t.Fatal(err)
	}
	h.fixture.cluster.Spec.Paused = ptr.To(true)
	if err := h.client.Update(h.ctx, h.fixture.cluster); err != nil {
		h.t.Fatal(err)
	}
	h.check("owner pause observed by cache", func() bool {
		object := &clusterv1.Cluster{}
		return h.cached.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.cluster), object) == nil && ptr.Deref(object.Spec.Paused, false)
	})
	h.clearObservations()
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.cluster), h.fixture.cluster); err != nil {
		h.t.Fatal(err)
	}
	h.fixture.cluster.Spec.Paused = ptr.To(false)
	if err := h.client.Update(h.ctx, h.fixture.cluster); err != nil {
		h.t.Fatal(err)
	}
	h.check("owner unpause wakes selected template", h.templateReady)
	h.check("owner unpause wakes selected machine", func() bool { return h.machineReason() == infrav1.WaitingForBootstrapDataReason })
}

func (h *regionalWatchHarness) checkSelectedParentDeletion() {
	h.t.Helper()
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.warsaw), h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.fixture.warsaw.Finalizers = []string{infrav1.ClusterFinalizer}
	if err := h.client.Update(h.ctx, h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	if err := h.client.Delete(h.ctx, h.fixture.warsaw); err != nil {
		h.t.Fatal(err)
	}
	h.check("selected parent deletion wakes machine", func() bool { return h.machineReason() == regionalMachineContextNotReadyReason })
	h.check("selected parent deletion wakes template", func() bool {
		object := &infrav1.OpenStackMachineTemplate{}
		if h.client.Get(h.ctx, client.ObjectKeyFromObject(h.fixture.template), object) != nil {
			return false
		}
		condition := conditions.Get(object, clusterv1.ReadyCondition)
		return condition != nil && condition.Status == metav1.ConditionFalse && condition.Reason == regionalMachineContextNotReadyReason
	})
}
