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

package webhooks

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

func regionalMachineSpecJSON(refJSON string) string {
	fields := `"flavor":{"id":"flavor-id"},"image":{"id":"image-id"}`
	if refJSON != "" {
		fields += `,"openStackClusterRef":` + refJSON
	}
	return "{" + fields + "}"
}

func regionalMachine(t *testing.T, refJSON string) *infrav1.OpenStackMachine {
	t.Helper()
	obj := &infrav1.OpenStackMachine{}
	NewWithT(t).Expect(json.Unmarshal([]byte(`{"metadata":{"name":"worker"},"spec":`+regionalMachineSpecJSON(refJSON)+`}`), obj)).To(Succeed())
	return obj
}

func regionalMachineTemplate(t *testing.T, refJSON string) *infrav1.OpenStackMachineTemplate {
	t.Helper()
	obj := &infrav1.OpenStackMachineTemplate{}
	NewWithT(t).Expect(json.Unmarshal([]byte(`{"metadata":{"name":"workers"},"spec":{"template":{"spec":`+regionalMachineSpecJSON(refJSON)+`}}}`), obj)).To(Succeed())
	return obj
}

func TestRegionalReferenceAdmissionNames(t *testing.T) {
	for _, tt := range []struct {
		name    string
		refJSON string
		wantErr bool
	}{
		{name: "legacy absent"},
		{name: "explicit region", refJSON: `{"name":"workers-warsaw"}`},
		{name: "DNS subdomain", refJSON: `{"name":"workers.warsaw"}`},
		{name: "empty reference", refJSON: `{}`, wantErr: true},
		{name: "empty name", refJSON: `{"name":""}`, wantErr: true},
		{name: "uppercase", refJSON: `{"name":"Warsaw"}`, wantErr: true},
		{name: "namespace escape", refJSON: `{"name":"other/workers"}`, wantErr: true},
		{name: "dot", refJSON: `{"name":"."}`, wantErr: true},
		{name: "too long", refJSON: `{"name":"` + strings.Repeat("a", 254) + `"}`, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			machine := regionalMachine(t, tt.refJSON)
			template := regionalMachineTemplate(t, tt.refJSON)
			ctx := admission.NewContextWithRequest(context.Background(), admission.Request{})
			_, machineCreateErr := (&openStackMachineWebhook{}).ValidateCreate(ctx, machine)
			_, machineUpdateErr := (&openStackMachineWebhook{}).ValidateUpdate(ctx, machine, regionalMachine(t, tt.refJSON))
			_, templateCreateErr := (&openStackMachineTemplateWebhook{}).ValidateCreate(ctx, template)
			_, templateUpdateErr := (&openStackMachineTemplateWebhook{}).ValidateUpdate(ctx, template, regionalMachineTemplate(t, tt.refJSON))
			// Topology may bypass immutability, but never name validation.
			dryRunTemplate := regionalMachineTemplate(t, tt.refJSON)
			dryRunTemplate.Annotations = map[string]string{clusterv1.TopologyDryRunAnnotation: ""}
			dryRunContext := admission.NewContextWithRequest(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{DryRun: ptr.To(true)}})
			_, dryRunErr := (&openStackMachineTemplateWebhook{}).ValidateUpdate(dryRunContext, template, dryRunTemplate)
			for _, err := range []error{machineCreateErr, machineUpdateErr, templateCreateErr, templateUpdateErr, dryRunErr} {
				if tt.wantErr {
					g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid for ref %s: %v", tt.name, err)
					g.Expect(err.Error()).To(ContainSubstring("openStackClusterRef.name"))
				} else {
					g.Expect(err).NotTo(HaveOccurred())
				}
			}
		})
	}
}

func TestRegionalReferenceAdmissionImmutability(t *testing.T) {
	for _, tt := range []struct {
		name string
		old  string
		new  string
	}{
		{name: "nil to explicit", new: `{"name":"workers-warsaw"}`},
		{name: "explicit to nil", old: `{"name":"workers-warsaw"}`},
		{name: "different target", old: `{"name":"workers-paris"}`, new: `{"name":"workers-warsaw"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			_, err := (&openStackMachineWebhook{}).ValidateUpdate(context.Background(), regionalMachine(t, tt.old), regionalMachine(t, tt.new))
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "machine reference must be immutable")

			for _, request := range []struct {
				name    string
				dryRun  bool
				skip    bool
				wantErr bool
			}{
				{name: "normal update", wantErr: true},
				{name: "annotation without dry run", skip: true, wantErr: true},
				{name: "dry run without annotation", dryRun: true, wantErr: true},
				{name: "topology dry run exception", dryRun: true, skip: true},
			} {
				t.Run(request.name, func(t *testing.T) {
					g := NewWithT(t)
					oldObj, newObj := regionalMachineTemplate(t, tt.old), regionalMachineTemplate(t, tt.new)
					if request.skip {
						newObj.Annotations = map[string]string{clusterv1.TopologyDryRunAnnotation: ""}
					}
					ctx := admission.NewContextWithRequest(context.Background(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{DryRun: ptr.To(request.dryRun)}})
					_, err := (&openStackMachineTemplateWebhook{}).ValidateUpdate(ctx, oldObj, newObj)
					g.Expect(err != nil).To(Equal(request.wantErr))
				})
			}
		})
	}
}

func TestRegionalReferenceAdmissionPreservesSubnetValidation(t *testing.T) {
	g := NewWithT(t)
	cluster := &infrav1.OpenStackCluster{}
	g.Expect(json.Unmarshal([]byte(`{"spec":{
		"bastion":{"enabled":false,"spec":`+regionalMachineSpecJSON(`{"name":"workers-warsaw"}`)+`},
		"managedSubnets":[{"cidr":"10.0.0.0/24"}],
		"failureDomainSubnets":[{"failureDomain":"","subnet":{"id":"00000000-0000-0000-0000-000000000001"}}]
	}}`), cluster)).To(Succeed())
	template := &infrav1.OpenStackClusterTemplate{}
	template.Spec.Template.Spec = cluster.Spec

	_, clusterErr := (&openStackClusterWebhook{}).ValidateCreate(context.Background(), cluster)
	_, templateErr := (&openStackClusterTemplateWebhook{}).ValidateCreate(context.Background(), template)
	for _, err := range []error{clusterErr, templateErr} {
		g.Expect(apierrors.IsInvalid(err)).To(BeTrue())
		g.Expect(err.Error()).To(ContainSubstring("bastion.spec.openStackClusterRef"))
		g.Expect(err.Error()).To(ContainSubstring("failureDomainSubnets[0].failureDomain"))
		g.Expect(err.Error()).To(ContainSubstring("cannot be used together with spec.managedSubnets"))
	}
}

func TestRegionalReferenceAdmissionBastionForbidden(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(map[bool]string{true: "enabled", false: "disabled"}[enabled], func(t *testing.T) {
			g := NewWithT(t)
			bastionJSON := `{"enabled":false,"spec":` + regionalMachineSpecJSON(`{"name":"workers-warsaw"}`) + `}`
			if enabled {
				bastionJSON = strings.Replace(bastionJSON, `"enabled":false`, `"enabled":true`, 1)
			}
			cluster := &infrav1.OpenStackCluster{}
			g.Expect(json.Unmarshal([]byte(`{"spec":{"bastion":`+bastionJSON+`}}`), cluster)).To(Succeed())
			template := &infrav1.OpenStackClusterTemplate{}
			g.Expect(json.Unmarshal([]byte(`{"spec":{"template":{"spec":{"bastion":`+bastionJSON+`}}}}`), template)).To(Succeed())

			_, createErr := (&openStackClusterWebhook{}).ValidateCreate(context.Background(), cluster)
			_, updateErr := (&openStackClusterWebhook{}).ValidateUpdate(context.Background(), &infrav1.OpenStackCluster{}, cluster)
			_, templateCreateErr := (&openStackClusterTemplateWebhook{}).ValidateCreate(context.Background(), template)
			_, templateUpdateErr := (&openStackClusterTemplateWebhook{}).ValidateUpdate(context.Background(), template.DeepCopy(), template)
			for _, err := range []error{createErr, updateErr, templateCreateErr, templateUpdateErr} {
				g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "bastion reference must be forbidden: %v", err)
				g.Expect(err.Error()).To(ContainSubstring("bastion.spec.openStackClusterRef"))
			}
		})
	}
}
