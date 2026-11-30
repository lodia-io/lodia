// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package envoygateway is Envoy Gateway's BackendTrafficPolicy as far as
// Workloads writes it, so that the manager's cache and its typed client serve
// the kind: Envoy Gateway's API lives in its main module, which Lodia does not
// take for three fields.
// +kubebuilder:object:generate=true
// +groupName=gateway.envoyproxy.io
package envoygateway

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is gateway.envoyproxy.io/v1alpha1.
	GroupVersion = schema.GroupVersion{Group: "gateway.envoyproxy.io", Version: "v1alpha1"}

	schemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds BackendTrafficPolicy and its list to a scheme.
	AddToScheme = schemeBuilder.AddToScheme
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &BackendTrafficPolicy{}, &BackendTrafficPolicyList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}

// BackendTrafficPolicy configures how Envoy reaches the backends of the
// routes it targets.
// +kubebuilder:object:root=true
type BackendTrafficPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec BackendTrafficPolicySpec `json:"spec"`
}

// BackendTrafficPolicySpec holds the fields Workloads writes.
type BackendTrafficPolicySpec struct {
	TargetRefs  []TargetReference `json:"targetRefs,omitempty"`
	RoutingType string            `json:"routingType,omitempty"`
	MergeType   string            `json:"mergeType,omitempty"`
}

// TargetReference names a route of the policy's namespace.
type TargetReference struct {
	Group string `json:"group"`
	Kind  string `json:"kind"`
	Name  string `json:"name"`
}

// BackendTrafficPolicyList is a list of BackendTrafficPolicies.
// +kubebuilder:object:root=true
type BackendTrafficPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []BackendTrafficPolicy `json:"items"`
}
