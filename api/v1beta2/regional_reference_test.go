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

package v1beta2

import (
	"encoding/json"
	"testing"

	. "github.com/onsi/gomega"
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
