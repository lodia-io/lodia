// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"

	"go.lodia.io/lodia/internal/admissionpolicy"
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
	if why := admissionpolicy.Unenforced(policy, binding); why != "" {
		return why
	}
	if created.Before(EnforcedFrom(policy, binding)) {
		return "created less than " + PolicyGrace.String() + " after the ValidatingAdmissionPolicy and its binding"
	}
	return ""
}
