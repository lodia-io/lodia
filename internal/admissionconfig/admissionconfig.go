// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package admissionconfig renders spec.apiServer.admission as the file kube-apiserver loads with --admission-control-config-file.
package admissionconfig

import (
	"cmp"
	"reflect"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/yamlsafe"
)

// EventRateLimit is off unless --enable-admission-plugins names it, and PodSecurity is on by default
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubeapiserver/options/plugins.go#L166-L197).
const EventRateLimit = "EventRateLimit"

type configuration struct {
	APIVersion string   `json:"apiVersion"`
	Kind       string   `json:"kind"`
	Plugins    []plugin `json:"plugins"`
}

type plugin struct {
	Name          string `json:"name"`
	Configuration any    `json:"configuration"`
}

type eventRateLimit struct {
	APIVersion string                     `json:"apiVersion"`
	Kind       string                     `json:"kind"`
	Limits     []lodiav1alpha1.EventLimit `json:"limits"`
}

type podSecurity struct {
	APIVersion string                              `json:"apiVersion"`
	Kind       string                              `json:"kind"`
	Defaults   *podSecurityDefaults                `json:"defaults,omitempty"`
	Exemptions lodiav1alpha1.PodSecurityExemptions `json:"exemptions"`
}

type podSecurityDefaults struct {
	Enforce        lodiav1alpha1.PodSecurityLevel   `json:"enforce,omitempty"`
	EnforceVersion lodiav1alpha1.PodSecurityVersion `json:"enforce-version,omitempty"`
	Audit          lodiav1alpha1.PodSecurityLevel   `json:"audit,omitempty"`
	AuditVersion   lodiav1alpha1.PodSecurityVersion `json:"audit-version,omitempty"`
	Warn           lodiav1alpha1.PodSecurityLevel   `json:"warn,omitempty"`
	WarnVersion    lodiav1alpha1.PodSecurityVersion `json:"warn-version,omitempty"`
}

// File sorts what the API takes in any order, so that another order alone replaces no API server.
func File(admission lodiav1alpha1.Admission) ([]byte, error) {
	file := configuration{APIVersion: "apiserver.config.k8s.io/v1", Kind: "AdmissionConfiguration"}
	if !reflect.ValueOf(admission.EventRateLimit).IsZero() {
		file.Plugins = append(file.Plugins, plugin{EventRateLimit, eventRateLimit{
			APIVersion: "eventratelimit.admission.k8s.io/v1alpha1",
			Kind:       "Configuration",
			Limits: slices.SortedFunc(slices.Values(admission.EventRateLimit.Limits), func(a, b lodiav1alpha1.EventLimit) int {
				return cmp.Compare(a.Type, b.Type)
			}),
		}})
	}
	if !reflect.ValueOf(admission.PodSecurity).IsZero() {
		exempt := *admission.PodSecurity.Exemptions.DeepCopy()
		// kube-apiserver refuses a name that stands twice
		// (https://github.com/kubernetes/pod-security-admission/blob/v0.38.0/admission/api/validation/validation.go#L68-L87).
		if !slices.Contains(exempt.Namespaces, metav1.NamespaceSystem) {
			exempt.Namespaces = append(exempt.Namespaces, metav1.NamespaceSystem)
		}
		for _, names := range [][]string{exempt.Usernames, exempt.Namespaces, exempt.RuntimeClasses} {
			slices.Sort(names)
		}
		file.Plugins = append(file.Plugins, plugin{"PodSecurity", podSecurity{
			APIVersion: "pod-security.admission.config.k8s.io/v1",
			Kind:       "PodSecurityConfiguration",
			Defaults:   (*podSecurityDefaults)(admission.PodSecurity.Defaults),
			Exemptions: exempt,
		}})
	}
	return yamlsafe.JSON(file)
}
