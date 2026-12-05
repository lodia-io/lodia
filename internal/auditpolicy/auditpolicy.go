// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package auditpolicy renders spec.apiServer.audit.policy as the file
// kube-apiserver loads with --audit-policy-file.
package auditpolicy

import (
	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/yamlsafe"
)

// File is policy as an audit.k8s.io/v1 Policy, in JSON with yamlsafe's
// escapes: kube-apiserver decodes it strictly into the group and version it
// names, which the copy's fields are, and reads JSON as it reads YAML
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/audit/policy/reader.go#L63-L101).
func File(policy lodiav1alpha1.AuditPolicy) ([]byte, error) {
	return yamlsafe.JSON(struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		lodiav1alpha1.AuditPolicy
	}{"audit.k8s.io/v1", "Policy", policy})
}
