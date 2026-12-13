// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// CIDR is an IPv4 or IPv6 network in CIDR notation, with no bits set beyond
// its prefix length.
// +kubebuilder:validation:MaxLength=43
// +kubebuilder:validation:XValidation:rule="isCIDR(self) && cidr(self) == cidr(self).masked()",message="must be a network in CIDR notation with no bits set beyond its prefix length"
type CIDR string

// Hostname is a lowercase DNS name: labels of at most 63 characters, and not
// digits and dots alone, which read as an IP address.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=253
// +kubebuilder:validation:XValidation:rule="self.matches('^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?([.][a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$') && !self.matches('^[0-9.]+$')",message="must be a lowercase DNS name"
type Hostname string

// LocalReference names an object in the same namespace.
type LocalReference struct {
	// name of the object.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`
}

// UIDReference names an object in the same namespace by its name and the one
// object that had that name, since a name can be taken again and a UID never;
// the object may be gone. A field that holds one is named fooRef, as the API
// conventions name a reference to another object.
type UIDReference struct {
	// name of the object.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	// uid of the object.
	// +required
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	UID types.UID `json:"uid,omitempty"`
}

// SecretReference names a Secret in a namespace.
type SecretReference struct {
	// name of the Secret.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	// namespace of the Secret.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
}

// LabelValue is a label's value: empty, or at most 63 alphanumerics, dashes,
// underscores and dots that begin and end with an alphanumeric.
// +kubebuilder:validation:MaxLength=63
// +kubebuilder:validation:XValidation:rule="self.matches('^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$')",message="must be a label's value: empty, or alphanumerics, dashes, underscores and dots that begin and end with an alphanumeric"
type LabelValue string

// Toleration is a pod's toleration as pod validation takes it, without the
// operators Lt and Gt.
// +kubebuilder:validation:XValidation:rule="has(self.key) || has(self.operator) && self.operator == 'Exists'",message="a toleration without a key has operator Exists"
// +kubebuilder:validation:XValidation:rule="!has(self.tolerationSeconds) || has(self.effect) && self.effect == 'NoExecute'",message="tolerationSeconds is set only with effect NoExecute"
// +kubebuilder:validation:XValidation:rule="!has(self.operator) || self.operator != 'Exists' || !has(self.value)",message="a toleration with operator Exists has no value"
type Toleration struct {
	// key is the taint's key, a label's name; without it, and with operator
	// Exists, the toleration matches every taint.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=317
	// +kubebuilder:validation:XValidation:rule="self.matches('^([a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]$') && (self.contains('/') ? size(self.split('/')[0]) <= 253 && size(self.split('/')[1]) <= 63 : size(self) <= 63)",message="must be a label's name: at most 63 alphanumerics, dashes, underscores and dots that begin and end with an alphanumeric, after a lowercase DNS subdomain of at most 253 characters and a slash"
	Key string `json:"key,omitempty"`

	// operator is Equal, the taint's value equal to value, or Exists, any
	// value; Equal by default.
	// +optional
	// +kubebuilder:validation:Enum=Equal;Exists
	Operator corev1.TolerationOperator `json:"operator,omitempty"`

	// value is the taint's value that operator Equal matches.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Value LabelValue `json:"value,omitempty"`

	// effect is the taint's effect, NoSchedule, PreferNoSchedule or NoExecute;
	// without it the toleration matches every effect.
	// +optional
	// +kubebuilder:validation:Enum=NoSchedule;PreferNoSchedule;NoExecute
	Effect corev1.TaintEffect `json:"effect,omitempty"`

	// tolerationSeconds is how long a pod stays on a node tainted NoExecute;
	// without it, for as long as the taint.
	// +optional
	TolerationSeconds *int64 `json:"tolerationSeconds,omitempty"`
}

// Resources are a container's requests and limits of cpu, memory and
// ephemeral-storage, as pod validation takes them. They merge over the
// operator's defaults.resources by name: a name set here, in requests or
// limits, takes this request and limit of that name together in place of the
// default's, and a name left out keeps the default's.
// +kubebuilder:validation:XValidation:rule="!has(self.requests) || !has(self.limits) || self.requests.all(k, !(k in self.limits) || quantity(string(self.requests[k])).compareTo(quantity(string(self.limits[k]))) <= 0)",message="a request cannot exceed its limit"
// +kubebuilder:validation:XValidation:rule="!has(self.requests) || self.requests.all(k, k == 'cpu' || (has(self.limits) && k in self.limits))",message="a memory or ephemeral-storage request needs a limit of the same name: it replaces the default's request and limit together, and without a limit the container would have none"
// +kubebuilder:validation:XValidation:rule="!has(self.limits) || !('ephemeral-storage' in self.limits) || quantity(string(self.limits['ephemeral-storage'])).isGreaterThan(quantity('0'))",message="an ephemeral-storage limit must be above zero: the kubelet evicts a pod whose use passes it"
type Resources struct {
	// requests are what the container is scheduled by.
	// +optional
	// +kubebuilder:validation:MaxProperties=3
	// +kubebuilder:validation:XValidation:rule="self.all(k, k in ['cpu', 'memory', 'ephemeral-storage'])",message="a control plane container takes cpu, memory and ephemeral-storage alone"
	// +kubebuilder:validation:XValidation:rule="self.all(k, !quantity(string(self[k])).isLessThan(quantity('0')))",message="a quantity cannot be negative"
	Requests corev1.ResourceList `json:"requests,omitempty"`

	// limits are the most the container may use. A limit without a
	// request becomes the request too, as Kubernetes defaults it.
	// +optional
	// +kubebuilder:validation:MaxProperties=3
	// +kubebuilder:validation:XValidation:rule="self.all(k, k in ['cpu', 'memory', 'ephemeral-storage'])",message="a control plane container takes cpu, memory and ephemeral-storage alone"
	// +kubebuilder:validation:XValidation:rule="self.all(k, !quantity(string(self[k])).isLessThan(quantity('0')))",message="a quantity cannot be negative"
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

// Requirements are r merged over defaults by resource name: a name r sets, in
// its requests or its limits, takes r's request and limit of that name
// together, and a name r leaves out keeps the defaults' pair. A nil r gives
// the defaults.
func (r *Resources) Requirements(defaults Resources) corev1.ResourceRequirements {
	var own Resources
	if r != nil {
		own = *r
	}
	merged := func(fallback, set corev1.ResourceList) corev1.ResourceList {
		out := corev1.ResourceList{}
		for name, quantity := range fallback {
			_, request := own.Requests[name]
			_, limit := own.Limits[name]
			if !request && !limit {
				out[name] = quantity.DeepCopy()
			}
		}
		for name, quantity := range set {
			out[name] = quantity.DeepCopy()
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}
	return corev1.ResourceRequirements{Requests: merged(defaults.Requests, own.Requests), Limits: merged(defaults.Limits, own.Limits)}
}
