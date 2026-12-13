// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"

	"go.lodia.io/lodia/internal/admissionpolicy"
)

// PolicyGrace is the age from which the write policy and its binding count,
// since each management API server enforces them only once it has loaded them
// (https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/admission/plugin/policy/generic/policy_source.go#L282-L325).
const PolicyGrace = 10 * time.Second

// PolicyName is the name of the write policy and of its binding in the chart.
func PolicyName(namespace string) string {
	return "discovery-documents.lodia.io-" + namespace
}

func EnforcedFrom(policy *admissionregistrationv1.ValidatingAdmissionPolicy, binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding) time.Time {
	latest := policy.CreationTimestamp.Time
	if binding.CreationTimestamp.After(latest) {
		latest = binding.CreationTimestamp.Time
	}
	return latest.Add(PolicyGrace)
}

// Unchecked says why the write policy may have missed an object, empty when it
// has checked it.
func Unchecked(policy *admissionregistrationv1.ValidatingAdmissionPolicy, binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding, created time.Time) string {
	if why := admissionpolicy.Unenforced(policy, binding); why != "" {
		return why
	}
	if created.Before(EnforcedFrom(policy, binding)) {
		return "created less than " + PolicyGrace.String() + " after the ValidatingAdmissionPolicy and its binding"
	}
	return ""
}
