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
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

func regionalOwnerCluster() *clusterv1.Cluster {
	return &clusterv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", Name: "workload", UID: types.UID("owner-uid")},
		Spec: clusterv1.ClusterSpec{InfrastructureRef: clusterv1.ContractVersionedObjectReference{
			APIGroup: infrav1.SchemeGroupVersion.Group, Kind: "OpenStackCluster", Name: "paris",
		}},
	}
}

func regionalOwnerReference() metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: clusterv1.GroupVersion.String(), Kind: "Cluster", Name: "workload", UID: types.UID("owner-uid"), Controller: ptr.To(true)}
}

type regionalRecordingReader struct {
	client.Reader
	keys []client.ObjectKey
	err  error
}

func (r *regionalRecordingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.keys = append(r.keys, key)
	if r.err != nil {
		return r.err
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func regionalReader(t *testing.T, objects ...client.Object) *regionalRecordingReader {
	t.Helper()
	g := NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(infrav1.AddToScheme(scheme)).To(Succeed())
	g.Expect(clusterv1.AddToScheme(scheme)).To(Succeed())
	return &regionalRecordingReader{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()}
}

func TestGetInfraClusterWithRef(t *testing.T) {
	for _, tt := range []struct {
		name       string
		ref        *infrav1.OpenStackClusterReference
		owners     []metav1.OwnerReference
		targetName string
		deleting   bool
		wantErr    bool
	}{
		{name: "legacy canonical without owner", targetName: "paris"},
		{name: "legacy canonical ignores foreign owner", targetName: "paris", owners: []metav1.OwnerReference{{APIVersion: "other.example/v1", Kind: "Cluster", Name: "foreign", UID: "other"}}},
		{name: "explicit selected region", ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}, targetName: "warsaw", owners: []metav1.OwnerReference{regionalOwnerReference()}},
		{name: "explicit canonical still validates ownership", ref: &infrav1.OpenStackClusterReference{Name: "paris"}, targetName: "paris", wantErr: true},
		{name: "deleting explicit target is returned for cleanup", ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}, targetName: "warsaw", owners: []metav1.OwnerReference{regionalOwnerReference()}, deleting: true},
		{name: "no adoption by cluster label", ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}, targetName: "warsaw", wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			target := &infrav1.OpenStackCluster{ObjectMeta: metav1.ObjectMeta{
				Namespace: "clusters", Name: tt.targetName, UID: "target-uid", OwnerReferences: tt.owners,
				Labels: map[string]string{clusterv1.ClusterNameLabel: "workload"},
			}}
			if tt.deleting {
				now := metav1.Now()
				target.DeletionTimestamp = &now
				target.Finalizers = []string{infrav1.ClusterFinalizer}
			}
			reader := regionalReader(t, target)
			got, err := GetInfraClusterWithRef(context.Background(), reader, regionalOwnerCluster(), tt.ref)
			if tt.wantErr {
				g.Expect(err).To(HaveOccurred())
				g.Expect(got).To(BeNil())
			} else {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(got.Name).To(Equal(tt.targetName))
				g.Expect(!got.DeletionTimestamp.IsZero()).To(Equal(tt.deleting))
			}
			g.Expect(reader.keys).To(Equal([]client.ObjectKey{{Namespace: "clusters", Name: tt.targetName}}))
		})
	}
}

func TestGetInfraClusterWithRefOwnerIdentity(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mutate  func(*metav1.OwnerReference)
		wantErr bool
	}{
		{name: "controller owner"},
		{name: "non-controller dual owner", mutate: func(ref *metav1.OwnerReference) { ref.Controller = ptr.To(false) }},
		{name: "controller flag omitted", mutate: func(ref *metav1.OwnerReference) { ref.Controller = nil }},
		{name: "served older CAPI owner version", mutate: func(ref *metav1.OwnerReference) { ref.APIVersion = "cluster.x-k8s.io/v1beta1" }},
		{name: "foreign group", mutate: func(ref *metav1.OwnerReference) { ref.APIVersion = "other.example/v1beta2" }, wantErr: true},
		{name: "wrong kind", mutate: func(ref *metav1.OwnerReference) { ref.Kind = "Machine" }, wantErr: true},
		{name: "foreign name", mutate: func(ref *metav1.OwnerReference) { ref.Name = "other-cluster" }, wantErr: true},
		{name: "recreated Cluster UID", mutate: func(ref *metav1.OwnerReference) { ref.UID = "retired-owner-uid" }, wantErr: true},
		{name: "missing owner UID", mutate: func(ref *metav1.OwnerReference) { ref.UID = "" }, wantErr: true},
		{name: "missing owner group", mutate: func(ref *metav1.OwnerReference) { ref.APIVersion = "v1" }, wantErr: true},
		{name: "missing owner version", mutate: func(ref *metav1.OwnerReference) { ref.APIVersion = "cluster.x-k8s.io/" }, wantErr: true},
		{name: "malformed owner version", mutate: func(ref *metav1.OwnerReference) { ref.APIVersion = "cluster.x-k8s.io/v1/bad" }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			owner := regionalOwnerReference()
			if tt.mutate != nil {
				tt.mutate(&owner)
			}
			// Composite remains the controlling owner; the CAPI Cluster can be a non-controller owner.
			target := &infrav1.OpenStackCluster{ObjectMeta: metav1.ObjectMeta{
				Namespace: "clusters", Name: "warsaw", OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "infrastructure.numspot.com/v1alpha1", Kind: "CompositeCluster", Name: "workload", UID: "composite-uid", Controller: ptr.To(true)}, owner,
				},
			}}
			_, err := GetInfraClusterWithRef(context.Background(), regionalReader(t, target), regionalOwnerCluster(), &infrav1.OpenStackClusterReference{Name: "warsaw"})
			g.Expect(err != nil).To(Equal(tt.wantErr))
		})
	}
}

func TestGetInfraClusterWithRefNoFallback(t *testing.T) {
	g := NewWithT(t)
	canonical := &infrav1.OpenStackCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", Name: "paris"}}
	foreignNamespace := &infrav1.OpenStackCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "elsewhere", Name: "warsaw", OwnerReferences: []metav1.OwnerReference{regionalOwnerReference()}}}
	reader := regionalReader(t, canonical, foreignNamespace)
	got, err := GetInfraClusterWithRef(context.Background(), reader, regionalOwnerCluster(), &infrav1.OpenStackClusterReference{Name: "warsaw"})
	g.Expect(got).To(BeNil())
	g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
	g.Expect(reader.keys).To(Equal([]client.ObjectKey{{Namespace: "clusters", Name: "warsaw"}}))
}

func TestGetInfraClusterWithRefReadErrorIdentity(t *testing.T) {
	for _, readErr := range []error{
		apierrors.NewNotFound(schema.GroupResource{Group: infrav1.SchemeGroupVersion.Group, Resource: "openstackclusters"}, "warsaw"),
		apierrors.NewForbidden(schema.GroupResource{Group: infrav1.SchemeGroupVersion.Group, Resource: "openstackclusters"}, "warsaw", errors.New("denied")),
		errors.New(strings.Repeat("private native error payload", 100)),
		context.Canceled,
	} {
		t.Run(readErr.Error()[:8], func(t *testing.T) {
			g := NewWithT(t)
			reader := &regionalRecordingReader{err: readErr}
			got, err := GetInfraClusterWithRef(context.Background(), reader, regionalOwnerCluster(), &infrav1.OpenStackClusterReference{Name: "warsaw"})
			g.Expect(got).To(BeNil())
			g.Expect(errors.Is(err, readErr)).To(BeTrue())
			g.Expect(apierrors.IsNotFound(err)).To(Equal(apierrors.IsNotFound(readErr)))
			g.Expect(apierrors.IsForbidden(err)).To(Equal(apierrors.IsForbidden(readErr)))
			g.Expect(len(err.Error())).To(BeNumerically("<", 512))
			g.Expect(err.Error()).NotTo(ContainSubstring("private native error payload"))

			// A nil reference retains the legacy fetch error, not a new wrapper or owner requirement.
			_, err = GetInfraClusterWithRef(context.Background(), reader, regionalOwnerCluster(), nil)
			g.Expect(err).To(BeIdenticalTo(readErr))
		})
	}
}

func TestOpenStackClusterNameForRef(t *testing.T) {
	for _, tt := range []struct {
		name    string
		ref     *infrav1.OpenStackClusterReference
		want    string
		wantErr bool
	}{
		{name: "canonical legacy", want: "paris"},
		{name: "explicit", ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}, want: "warsaw"},
		{name: "DNS subdomain", ref: &infrav1.OpenStackClusterReference{Name: "region.warsaw"}, want: "region.warsaw"},
		{name: "empty does not fall back", ref: &infrav1.OpenStackClusterReference{}, wantErr: true},
		{name: "invalid does not fall back", ref: &infrav1.OpenStackClusterReference{Name: "wrong/namespace"}, wantErr: true},
		{name: "uppercase", ref: &infrav1.OpenStackClusterReference{Name: "WARSAW"}, wantErr: true},
		{name: "oversized diagnostic is bounded", ref: &infrav1.OpenStackClusterReference{Name: strings.Repeat("a", 10000)}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			got, err := OpenStackClusterNameForRef(regionalOwnerCluster(), tt.ref)
			g.Expect(got).To(Equal(tt.want))
			g.Expect(err != nil).To(Equal(tt.wantErr))
			if err != nil {
				g.Expect(len(err.Error())).To(BeNumerically("<", 512))
			}
		})
	}
}

func TestGetInfraClusterWithRefRejectsInvalidSelectionBeforeRead(t *testing.T) {
	for _, tt := range []struct {
		name  string
		owner *clusterv1.Cluster
		ref   *infrav1.OpenStackClusterReference
	}{
		{name: "nil owner", ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}},
		{name: "empty target", owner: regionalOwnerCluster(), ref: &infrav1.OpenStackClusterReference{}},
		{name: "invalid target", owner: regionalOwnerCluster(), ref: &infrav1.OpenStackClusterReference{Name: "other/warsaw"}},
		{name: "missing owner UID", owner: &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", Name: "workload"}}, ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}},
		{name: "missing owner namespace", owner: &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "workload", UID: "uid"}}, ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}},
		{name: "missing owner name", owner: &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Namespace: "clusters", UID: "uid"}}, ref: &infrav1.OpenStackClusterReference{Name: "warsaw"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			reader := &regionalRecordingReader{err: errors.New("must not read")}
			got, err := GetInfraClusterWithRef(context.Background(), reader, tt.owner, tt.ref)
			g.Expect(got).To(BeNil())
			g.Expect(err).To(HaveOccurred())
			g.Expect(reader.keys).To(BeEmpty())
		})
	}
}
