// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package envoygateway is the part of Envoy Gateway's BackendTrafficPolicy that
// Workloads writes. Upstream's types live in its main module, which Lodia does
// not take for three fields.
// +kubebuilder:object:generate=true
// +groupName=gateway.envoyproxy.io
package envoygateway

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

var (
	GroupVersion = schema.GroupVersion{Group: "gateway.envoyproxy.io", Version: "v1alpha1"}

	schemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	AddToScheme = schemeBuilder.AddToScheme
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &BackendTrafficPolicy{}, &BackendTrafficPolicyList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}

// +kubebuilder:object:root=true
type BackendTrafficPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec BackendTrafficPolicySpec `json:"spec"`
}

type BackendTrafficPolicySpec struct {
	TargetRefs  []gatewayv1.LocalPolicyTargetReference `json:"targetRefs,omitempty"`
	RoutingType string                                 `json:"routingType,omitempty"`
	MergeType   string                                 `json:"mergeType,omitempty"`
}

// +kubebuilder:object:root=true
type BackendTrafficPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []BackendTrafficPolicy `json:"items"`
}
