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
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	infrav1 "sigs.k8s.io/cluster-api-provider-openstack/api/v1beta2"
)

const rootVolumeName = "root"

func validateOpenStackClusterReference(ref *infrav1.OpenStackClusterReference, fldPath *field.Path) field.ErrorList {
	if ref == nil {
		return nil
	}
	if ref.Name == "" {
		return field.ErrorList{field.Required(fldPath.Child("name"), "must not be empty")}
	}
	if len(validation.IsDNS1123Subdomain(ref.Name)) != 0 {
		// Do not copy an arbitrary invalid value into admission diagnostics.
		return field.ErrorList{field.Invalid(fldPath.Child("name"), nil, "must be a valid Kubernetes object name (DNS subdomain)")}
	}
	return nil
}

func validateBastionOpenStackClusterReference(bastion *infrav1.Bastion, fldPath *field.Path) field.ErrorList {
	if bastion == nil || bastion.Spec == nil || bastion.Spec.OpenStackClusterRef == nil {
		return nil
	}
	return field.ErrorList{field.Forbidden(fldPath.Child("spec", "openStackClusterRef"), "cannot be set in a bastion spec")}
}

// validateSecurityGroupRulesRemoteMutualExclusion validates that remote* fields
// are mutually exclusive in security group rules. The getRemoteFields function
// extracts whether each remote field is set from a rule of any version.
func validateSecurityGroupRulesRemoteMutualExclusion[T any](
	rules []T,
	fldPath *field.Path,
	getRemoteFields func(*T) (hasRemoteManagedGroups, hasRemoteGroupID, hasRemoteIPPrefix bool),
) field.ErrorList {
	var allErrs field.ErrorList
	for i := range rules {
		hasRMG, hasRGID, hasRIP := getRemoteFields(&rules[i])
		count := 0
		if hasRMG {
			count++
		}
		if hasRGID {
			count++
		}
		if hasRIP {
			count++
		}
		if count > 1 {
			allErrs = append(allErrs, field.Forbidden(fldPath.Index(i), "only one of remoteManagedGroups, remoteGroupID, or remoteIPPrefix can be set"))
		}
	}
	return allErrs
}
