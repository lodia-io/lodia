// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package admissionpolicy says whether an admission policy that Lodia relies on
// is in force (docs/decisions/no-admission-webhooks.md). It links neither
// controller-runtime nor Lodia's API, since lodia-tunnel imports it, too.
package admissionpolicy

import (
	"slices"
	"strconv"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
)

// Unenforced says why the policy is not in force, empty where it is.
func Unenforced(policy *admissionregistrationv1.ValidatingAdmissionPolicy, binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding) string {
	switch {
	case policy == nil:
		return "the ValidatingAdmissionPolicy does not exist"
	case binding == nil:
		return "its binding does not exist"
	case binding.Spec.PolicyName != policy.Name:
		return "its binding names the policy " + strconv.Quote(binding.Spec.PolicyName)
	case !slices.Contains(binding.Spec.ValidationActions, admissionregistrationv1.Deny):
		return "its binding does not Deny"
	case binding.Spec.MatchResources != nil:
		return "its binding narrows matchResources"
	case binding.Spec.ParamRef != nil:
		return "its binding has a paramRef"
	}
	return ""
}
