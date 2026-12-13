// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// Audit configures the API server's audit log.
type Audit struct {
	// policy is the audit policy the API server records requests by:
	// kube-apiserver's audit.k8s.io/v1 Policy field for field, without its
	// object metadata.
	// +required
	Policy AuditPolicy `json:"policy,omitzero"`
}

// AuditPolicy is kube-apiserver's audit.k8s.io/v1 Policy.
// +kubebuilder:validation:XValidation:rule="self.rules.map(r, (has(r.users) ? size(r.users) : 0) + (has(r.userGroups) ? size(r.userGroups) : 0) + (has(r.verbs) ? size(r.verbs) : 0) + (has(r.namespaces) ? size(r.namespaces) : 0) + (has(r.nonResourceURLs) ? size(r.nonResourceURLs) : 0) + (has(r.resources) ? r.resources.map(g, 1 + (has(g.resources) ? size(g.resources) : 0) + (has(g.resourceNames) ? size(g.resourceNames) : 0)).sum() : 0)).sum() <= 160",message="the rules hold at most 160 entries in all, each user, user group, verb, namespace, non-resource URL, group of resources, resource and resource name counting one, so that the policy's file fits a ConfigMap"
type AuditPolicy struct {
	// rules give a request the level of the first that matches it, None when
	// none does.
	// +required
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Rules []AuditPolicyRule `json:"rules"`

	// omitStages are the stages no event is recorded at, beside each rule's
	// own.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	OmitStages []AuditStage `json:"omitStages,omitempty"`

	// omitManagedFields leaves the managed fields out of the request and
	// response bodies an event records, unless a rule says otherwise.
	// +optional
	OmitManagedFields bool `json:"omitManagedFields,omitempty"`
}

// AuditPolicyRule gives the requests it matches a level.
// +kubebuilder:validation:XValidation:rule="!has(self.nonResourceURLs) || size(self.nonResourceURLs) == 0 || (!has(self.resources) || size(self.resources) == 0) && (!has(self.namespaces) || size(self.namespaces) == 0)",message="a rule matches non-resource URLs or resources and namespaces, not both"
type AuditPolicyRule struct {
	// level is what an event of a request the rule matches records:
	// None, nothing; Metadata, who asked for what; Request, the
	// request's body too; RequestResponse, both bodies. The body of a
	// Secret holds its values.
	// +required
	Level AuditLevel `json:"level"`

	// users are the names of the users the rule matches, every user when
	// empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=1024
	Users []string `json:"users,omitempty"`

	// userGroups are the groups whose members the rule matches, every group
	// when empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=1024
	UserGroups []string `json:"userGroups,omitempty"`

	// verbs the rule matches, every verb when empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	Verbs []string `json:"verbs,omitempty"`

	// resources the rule matches, every resource of every group when empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Resources []AuditGroupResources `json:"resources,omitempty"`

	// namespaces the rule matches, "" matching resources outside any
	// namespace, and every namespace when empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=253
	Namespaces []string `json:"namespaces,omitempty"`

	// nonResourceURLs are the paths outside the API the rule matches, each
	// * or a path that starts with / and may end with *.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=512
	// +kubebuilder:validation:items:XValidation:rule="self == '*' || self.matches('^/[^*]*[*]?$')",message="must be * or a path that starts with /, with * at most as its last character"
	NonResourceURLs []string `json:"nonResourceURLs,omitempty"`

	// omitStages are the stages no event of a request the rule matches is
	// recorded at, beside the policy's.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	OmitStages []AuditStage `json:"omitStages,omitempty"`

	// omitManagedFields says for the requests the rule matches, when set,
	// what the policy's omitManagedFields says for the others.
	// +optional
	OmitManagedFields *bool `json:"omitManagedFields,omitempty"`
}

// AuditGroupResources are resources of one API group.
// +kubebuilder:validation:XValidation:rule="!has(self.resourceNames) || size(self.resourceNames) == 0 || has(self.resources) && size(self.resources) > 0",message="resourceNames needs resources"
type AuditGroupResources struct {
	// @todo: refuses * while a tenant can run 1.35, whose kube-apiserver refuses it; remove with todo.md's item on the audit policy's group *.

	// group is the resources' API group, empty for the core group.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self == '' || self == '*' || self.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$')",message="must be empty, for the core group, or a lowercase DNS subdomain"
	// +kubebuilder:validation:XValidation:rule="self != '*'",message="* matches every group only from Kubernetes 1.36, and kube-apiserver 1.35 refuses it: name each group"
	Group string `json:"group,omitempty"`

	// resources the rule matches in the group: pods, pods/log for a
	// subresource, * for every resource and subresource, pods/* for every
	// subresource of pods and */scale for every scale subresource; every
	// resource of the group when empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=253
	Resources []string `json:"resources,omitempty"`

	// resourceNames are the names of the objects the rule matches, which
	// need resources, every object when empty.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=253
	ResourceNames []string `json:"resourceNames,omitempty"`
}

// AuditLevel is what an event records: None, nothing; Metadata, the request's
// metadata; Request, its body too; RequestResponse, the response's body too.
// +kubebuilder:validation:Enum=None;Metadata;Request;RequestResponse
type AuditLevel string

// AuditStage is a stage of a request an event is recorded at.
// +kubebuilder:validation:Enum=RequestReceived;ResponseStarted;ResponseComplete;Panic
type AuditStage string
