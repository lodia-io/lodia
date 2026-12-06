// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"slices"
	"strconv"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
)

// PolicyGrace is how long after the write policy and its binding are created
// a write counts as checked by them: each management API server enforces a
// binding only once it has loaded it
// (https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/admission/plugin/policy/generic/policy_source.go#L282-L325).
const PolicyGrace = 10 * time.Second

// PolicyName names the write policy of the documents in a namespace, and its
// binding.
func PolicyName(namespace string) string {
	return "discovery-documents.lodia.io-" + namespace
}

// Unenforced says why the write policy is not in place, empty when it is: the
// policy and a binding that names it, denies, and is narrowed by neither
// matchResources nor a paramRef. A nil object is one that does not exist.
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

// EnforcedFrom is the first creation time of an object the policy and its
// binding checked: PolicyGrace after the later of the two.
func EnforcedFrom(policy *admissionregistrationv1.ValidatingAdmissionPolicy, binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding) time.Time {
	latest := policy.CreationTimestamp.Time
	if binding.CreationTimestamp.After(latest) {
		latest = binding.CreationTimestamp.Time
	}
	return latest.Add(PolicyGrace)
}

// Unchecked says why an object created at created may have escaped the write
// policy, empty when the policy checked it.
func Unchecked(policy *admissionregistrationv1.ValidatingAdmissionPolicy, binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding, created time.Time) string {
	if why := Unenforced(policy, binding); why != "" {
		return why
	}
	if created.Before(EnforcedFrom(policy, binding)) {
		return "created less than " + PolicyGrace.String() + " after the ValidatingAdmissionPolicy and its binding"
	}
	return ""
}
