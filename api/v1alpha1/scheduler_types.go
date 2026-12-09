// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// NodeResourcesFit configures kube-scheduler's NodeResourcesFit plugin on its
// default profile.
type NodeResourcesFit struct {
	// scoringStrategy is how the plugin scores the nodes a pod fits on, for
	// the pods that run under the default scheduler.
	// +required
	ScoringStrategy ScoringStrategy `json:"scoringStrategy,omitzero"`
}

// ScoringStrategy is the field of kube-scheduler's NodeResourcesFitArgs of the
// same name, field for field but for RequestedToCapacityRatio and its shape,
// which it leaves out
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/kube-scheduler/config/v1/types_pluginargs.go#L143-L148,
// https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/kube-scheduler/config/v1/types_pluginargs.go#L196-L219).
type ScoringStrategy struct {
	// type is LeastAllocated, which prefers the nodes with the most of the
	// resources left and spreads pods across nodes, kube-scheduler's default,
	// or MostAllocated, which prefers the nodes with the least of the resources
	// left and packs pods onto fewer nodes. The scheduler's default spreading
	// of one workload's replicas is scored beside either and can outweigh it.
	// +required
	Type ScoringStrategyType `json:"type,omitempty"`

	// resources are the resources whose use a node's score counts, each with a
	// weight against the others, each name once. A resource other than cpu,
	// memory and ephemeral-storage weighs nothing for a pod that does not
	// request it. The API server writes cpu and memory, each at weight 1, when
	// the field is left out. The list is atomic, so that a server-side apply
	// that names resources replaces the ones the API server wrote after an
	// apply that left them out, which belong to no field manager.
	// +optional
	// +listType=atomic
	// +kubebuilder:default={{name: "cpu", weight: 1}, {name: "memory", weight: 1}}
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:XValidation:rule="self.all(r, self.exists_one(s, s.name == r.name))",message="each name appears once"
	Resources []ScoringResource `json:"resources,omitempty"`
}

// ScoringStrategyType is how NodeResourcesFit scores a node: LeastAllocated, by
// the share of each resource it has left; MostAllocated, by the share it has
// taken.
// +kubebuilder:validation:Enum=LeastAllocated;MostAllocated
type ScoringStrategyType string

// ScoringResource is a resource a node's score counts, and its weight.
type ScoringResource struct {
	// name is the resource's name, as a pod's request names it: cpu, memory,
	// ephemeral-storage or an extended resource such as nvidia.com/gpu.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=317
	// +kubebuilder:validation:XValidation:rule="!format.qualifiedName().validate(self).hasValue()",message="must be a qualified name, as the name of a resource a pod requests is"
	Name string `json:"name,omitempty"`

	// weight is the resource's weight against the others', 1 to 100. The API
	// server writes 1 when the field is left out.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	Weight int64 `json:"weight,omitempty"`
}
