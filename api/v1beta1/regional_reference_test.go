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

package v1beta1

import (
	"encoding/json"
	"testing"

	. "github.com/onsi/gomega"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

func TestOpenStackClusterRefJSON(t *testing.T) {
	g := NewWithT(t)
	machine := &OpenStackMachine{}
	g.Expect(json.Unmarshal([]byte(`{"spec":{"openStackClusterRef":{"name":"warsaw"}}}`), machine)).To(Succeed())
	g.Expect(machine.Spec.OpenStackClusterRef).To(Equal(&OpenStackClusterReference{Name: "warsaw"}))
	data, err := json.Marshal(machine)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(data)).To(ContainSubstring(`"openStackClusterRef":{"name":"warsaw"}`))

	template := &OpenStackMachineTemplate{}
	g.Expect(json.Unmarshal([]byte(`{"spec":{"template":{"spec":{"openStackClusterRef":{"name":"warsaw"}}}}}`), template)).To(Succeed())
	g.Expect(template.Spec.Template.Spec.OpenStackClusterRef).To(Equal(&OpenStackClusterReference{Name: "warsaw"}))
	legacy, err := json.Marshal(OpenStackMachineSpec{})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(legacy)).NotTo(ContainSubstring("openStackClusterRef"))
}

func TestOpenStackClusterRefDeepCopy(t *testing.T) {
	t.Run("machine", func(t *testing.T) {
		g := NewWithT(t)
		source := &OpenStackMachine{Spec: OpenStackMachineSpec{OpenStackClusterRef: &OpenStackClusterReference{Name: "warsaw"}}}
		clonedMachine := source.DeepCopy()
		g.Expect(clonedMachine.Spec.OpenStackClusterRef).To(Equal(source.Spec.OpenStackClusterRef))
		g.Expect(clonedMachine.Spec.OpenStackClusterRef).NotTo(BeIdenticalTo(source.Spec.OpenStackClusterRef))
		clonedMachine.Spec.OpenStackClusterRef.Name = "paris"
		g.Expect(source.Spec.OpenStackClusterRef.Name).To(Equal("warsaw"))
	})
	t.Run("template", func(t *testing.T) {
		g := NewWithT(t)
		source := &OpenStackMachineTemplate{Spec: OpenStackMachineTemplateSpec{Template: OpenStackMachineTemplateResource{Spec: OpenStackMachineSpec{OpenStackClusterRef: &OpenStackClusterReference{Name: "warsaw"}}}}}
		clonedTemplate := source.DeepCopy()
		g.Expect(clonedTemplate.Spec.Template.Spec.OpenStackClusterRef).NotTo(BeIdenticalTo(source.Spec.Template.Spec.OpenStackClusterRef))
		clonedTemplate.Spec.Template.Spec.OpenStackClusterRef.Name = "paris"
		g.Expect(source.Spec.Template.Spec.OpenStackClusterRef.Name).To(Equal("warsaw"))
	})
}

func TestOpenStackClusterRefConversion(t *testing.T) {
	for _, tt := range []struct {
		name string
		ref  *OpenStackClusterReference
	}{
		{name: "legacy nil"},
		{name: "explicit context", ref: &OpenStackClusterReference{Name: "warsaw"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var hubRef *infrav1.OpenStackClusterReference
			if tt.ref != nil {
				hubRef = &infrav1.OpenStackClusterReference{Name: tt.ref.Name}
			}
			t.Run("machine to hub", func(t *testing.T) {
				g := NewWithT(t)
				source := &OpenStackMachine{Spec: OpenStackMachineSpec{OpenStackClusterRef: tt.ref}}
				hub := &infrav1.OpenStackMachine{}
				g.Expect(source.ConvertTo(hub)).To(Succeed())
				g.Expect(hub.Spec.OpenStackClusterRef).To(Equal(hubRef))
			})
			t.Run("machine from hub without stashed data", func(t *testing.T) {
				g := NewWithT(t)
				hub := &infrav1.OpenStackMachine{Spec: infrav1.OpenStackMachineSpec{OpenStackClusterRef: hubRef}}
				spoke := &OpenStackMachine{}
				g.Expect(spoke.ConvertFrom(hub)).To(Succeed())
				g.Expect(spoke.Spec.OpenStackClusterRef).To(Equal(tt.ref))
			})
			t.Run("template to hub", func(t *testing.T) {
				g := NewWithT(t)
				source := &OpenStackMachineTemplate{Spec: OpenStackMachineTemplateSpec{Template: OpenStackMachineTemplateResource{Spec: OpenStackMachineSpec{OpenStackClusterRef: tt.ref}}}}
				hub := &infrav1.OpenStackMachineTemplate{}
				g.Expect(source.ConvertTo(hub)).To(Succeed())
				g.Expect(hub.Spec.Template.Spec.OpenStackClusterRef).To(Equal(hubRef))
			})
			t.Run("template from hub without stashed data", func(t *testing.T) {
				g := NewWithT(t)
				hub := &infrav1.OpenStackMachineTemplate{Spec: infrav1.OpenStackMachineTemplateSpec{Template: infrav1.OpenStackMachineTemplateResource{Spec: infrav1.OpenStackMachineSpec{OpenStackClusterRef: hubRef}}}}
				spoke := &OpenStackMachineTemplate{}
				g.Expect(spoke.ConvertFrom(hub)).To(Succeed())
				g.Expect(spoke.Spec.Template.Spec.OpenStackClusterRef).To(Equal(tt.ref))
			})
		})
	}
}
