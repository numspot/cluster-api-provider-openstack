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

package apivalidations

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1beta1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta1"
	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

func regionalValidationMachine(namespace string) *infrav1.OpenStackMachine {
	return &infrav1.OpenStackMachine{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, GenerateName: "regional-machine-"},
		Spec: infrav1.OpenStackMachineSpec{
			Flavor:              infrav1.FlavorParam{Filter: &infrav1.FlavorFilter{Name: ptr.To("test-flavor")}},
			Image:               infrav1.ImageParam{Filter: &infrav1.ImageFilter{Name: ptr.To("test-image")}},
			OpenStackClusterRef: &infrav1.OpenStackClusterReference{Name: "demo-infra-waw"},
		},
	}
}

func regionalValidationTemplate(namespace string) *infrav1.OpenStackMachineTemplate {
	result := &infrav1.OpenStackMachineTemplate{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, GenerateName: "regional-template-"}}
	result.Spec.Template.Spec = regionalValidationMachine(namespace).Spec
	return result
}

var _ = Describe("Regional infrastructure reference API", func() {
	It("preserves machine references through both served versions and storage reads", func() {
		namespace := createNamespace()
		machine := regionalValidationMachine(namespace.Name)
		Expect(k8sClient.Create(ctx, machine)).To(Succeed(), "target existence is a reconcile concern, not an admission dependency")

		spoke := &infrav1beta1.OpenStackMachine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(machine), spoke)).To(Succeed())
		Expect(spoke.Spec.OpenStackClusterRef).NotTo(BeNil())
		Expect(spoke.Spec.OpenStackClusterRef.Name).To(Equal("demo-infra-waw"))
		spoke.Spec.ProviderID = ptr.To("openstack:///test-server")
		Expect(k8sClient.Update(ctx, spoke)).To(Succeed(), "allowed updates must not prune the selected context")
		hub := &infrav1.OpenStackMachine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(machine), hub)).To(Succeed())
		Expect(hub.Spec.OpenStackClusterRef).NotTo(BeNil())
		Expect(hub.Spec.OpenStackClusterRef.Name).To(Equal("demo-infra-waw"))

		legacyCreate := &infrav1beta1.OpenStackMachine{}
		Expect(legacyCreate.ConvertFrom(machine)).To(Succeed())
		legacyCreate.ObjectMeta = metav1.ObjectMeta{Namespace: namespace.Name, GenerateName: "regional-beta1-"}
		Expect(k8sClient.Create(ctx, legacyCreate)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(legacyCreate), hub)).To(Succeed())
		Expect(hub.Spec.OpenStackClusterRef).NotTo(BeNil())
		Expect(hub.Spec.OpenStackClusterRef.Name).To(Equal("demo-infra-waw"))

		list := &infrav1.OpenStackMachineList{}
		Expect(k8sClient.List(ctx, list, client.InNamespace(namespace.Name))).To(Succeed())
		Expect(list.Items).To(HaveLen(2))
		for i := range list.Items {
			Expect(list.Items[i].Spec.OpenStackClusterRef).NotTo(BeNil())
			Expect(list.Items[i].Spec.OpenStackClusterRef.Name).To(Equal("demo-infra-waw"))
		}
	})

	It("preserves template references through both served versions", func() {
		namespace := createNamespace()
		template := regionalValidationTemplate(namespace.Name)
		Expect(k8sClient.Create(ctx, template)).To(Succeed())
		spoke := &infrav1beta1.OpenStackMachineTemplate{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(template), spoke)).To(Succeed())
		Expect(spoke.Spec.Template.Spec.OpenStackClusterRef).NotTo(BeNil())
		Expect(spoke.Spec.Template.Spec.OpenStackClusterRef.Name).To(Equal("demo-infra-waw"))

		legacyCreate := &infrav1beta1.OpenStackMachineTemplate{}
		Expect(legacyCreate.ConvertFrom(template)).To(Succeed())
		legacyCreate.ObjectMeta = metav1.ObjectMeta{Namespace: namespace.Name, GenerateName: "regional-template-beta1-"}
		Expect(k8sClient.Create(ctx, legacyCreate)).To(Succeed())
		hub := &infrav1.OpenStackMachineTemplate{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(legacyCreate), hub)).To(Succeed())
		Expect(hub.Spec.Template.Spec.OpenStackClusterRef).NotTo(BeNil())
		Expect(hub.Spec.Template.Spec.OpenStackClusterRef.Name).To(Equal("demo-infra-waw"))
	})

	It("rejects an explicit empty or invalid context name", func() {
		namespace := createNamespace()
		for _, name := range []string{"", "Wrong Namespace/cluster", strings.Repeat("a", 254)} {
			machine := regionalValidationMachine(namespace.Name)
			machine.Spec.OpenStackClusterRef.Name = name
			Expect(k8sClient.Create(ctx, machine)).NotTo(Succeed())
			template := regionalValidationTemplate(namespace.Name)
			template.Spec.Template.Spec.OpenStackClusterRef.Name = name
			Expect(k8sClient.Create(ctx, template)).NotTo(Succeed())
		}
	})

	It("rejects setting, clearing and retargeting an existing machine context", func() {
		namespace := createNamespace()
		for _, operation := range []string{"set", "clear", "retarget"} {
			machine := regionalValidationMachine(namespace.Name)
			if operation == "set" {
				machine.Spec.OpenStackClusterRef = nil
			}
			Expect(k8sClient.Create(ctx, machine)).To(Succeed())
			switch operation {
			case "set":
				machine.Spec.OpenStackClusterRef = &infrav1.OpenStackClusterReference{Name: "demo-infra-waw"}
			case "clear":
				machine.Spec.OpenStackClusterRef = nil
			case "retarget":
				machine.Spec.OpenStackClusterRef.Name = "demo-infra-paris"
			}
			Expect(k8sClient.Update(ctx, machine)).NotTo(Succeed())
		}
	})

	It("rejects setting, clearing and retargeting an existing template context", func() {
		namespace := createNamespace()
		for _, operation := range []string{"set", "clear", "retarget"} {
			template := regionalValidationTemplate(namespace.Name)
			if operation == "set" {
				template.Spec.Template.Spec.OpenStackClusterRef = nil
			}
			Expect(k8sClient.Create(ctx, template)).To(Succeed())
			switch operation {
			case "set":
				template.Spec.Template.Spec.OpenStackClusterRef = &infrav1.OpenStackClusterReference{Name: "demo-infra-waw"}
			case "clear":
				template.Spec.Template.Spec.OpenStackClusterRef = nil
			case "retarget":
				template.Spec.Template.Spec.OpenStackClusterRef.Name = "demo-infra-paris"
			}
			Expect(k8sClient.Update(ctx, template)).NotTo(Succeed())
		}
	})

	It("forbids machine context references in enabled and disabled bastions", func() {
		namespace := createNamespace()
		for _, enabled := range []bool{false, true} {
			machine := regionalValidationMachine(namespace.Name)
			machine.Spec.OpenStackClusterRef = nil
			cluster := &infrav1.OpenStackCluster{
				ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, GenerateName: "regional-cluster-"},
				Spec: infrav1.OpenStackClusterSpec{
					IdentityRef: infrav1.OpenStackIdentityReference{Name: "test-creds", CloudName: "test-cloud"},
					Bastion:     &infrav1.Bastion{Enabled: ptr.To(enabled), Spec: machine.Spec.DeepCopy()},
				},
			}
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed(), "the same bastion without a selector must be valid")
			cluster.ObjectMeta = metav1.ObjectMeta{Namespace: namespace.Name, GenerateName: "regional-cluster-forbidden-"}
			cluster.Spec.Bastion.Spec.OpenStackClusterRef = &infrav1.OpenStackClusterReference{Name: "another-context"}
			err := k8sClient.Create(ctx, cluster)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("openStackClusterRef"))
		}
	})
})
