// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// Admission configures the admission plugins of kube-apiserver that read a configuration, one field for each.
// +kubebuilder:validation:MinProperties=1
type Admission struct {
	// eventRateLimit turns on the plugin EventRateLimit, which refuses the Events above its limits; absent, the plugin is off.
	// It counts the Events of the core API group, and none that a client writes through events.k8s.io.
	// +optional
	EventRateLimit EventRateLimit `json:"eventRateLimit,omitzero"`

	// podSecurity configures the plugin PodSecurity, which is on by default; absent, only the labels of a namespace hold its pods to a level.
	// +optional
	PodSecurity PodSecurity `json:"podSecurity,omitzero"`
}

// EventRateLimit is the configuration of kube-apiserver's plugin of the same name, field for field.
type EventRateLimit struct {
	// limits are the limits, each on another count of Events; an Event has to pass all of them.
	// Each API server counts by itself, so more replicas let more Events through.
	// +required
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=4
	Limits []EventLimit `json:"limits,omitempty"`
}

// EventLimit is a limit on the Events that share a bucket.
// +kubebuilder:validation:XValidation:rule="self.type != 'Server' || !has(self.cacheSize)",message="Server has one bucket, so it takes no cacheSize"
type EventLimit struct {
	// type is what has a bucket of its own: Server, the whole API server; Namespace, each namespace; User, each user; SourceAndObject, each pair of an Event's source and the object it is about.
	// +required
	Type EventLimitType `json:"type,omitempty"`

	// qps is how many Events a second a bucket gains, up to its burst.
	// +required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=2147483647
	QPS int32 `json:"qps,omitempty"`

	// burst is how many Events a full bucket lets through at once.
	// +required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=2147483647
	Burst int32 `json:"burst,omitempty"`

	// cacheSize is how many buckets the API server keeps, 4096 by default.
	// One that it drops is full again when its next Event comes.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65536
	CacheSize int32 `json:"cacheSize,omitempty"`
}

// EventLimitType is what has a bucket of its own.
// +kubebuilder:validation:Enum=Server;Namespace;User;SourceAndObject
type EventLimitType string

// PodSecurity is the configuration of kube-apiserver's plugin of the same name, field for field.
// +kubebuilder:validation:MinProperties=1
type PodSecurity struct {
	// defaults hold the pods of a namespace without a pod-security.kubernetes.io label for that mode.
	// +optional
	Defaults *PodSecurityDefaults `json:"defaults,omitempty"`

	// exemptions name the pods that are checked in no mode, whatever the labels of their namespace.
	// The namespace kube-system is always among them, since the cluster's own pods run there.
	// +optional
	Exemptions PodSecurityExemptions `json:"exemptions,omitzero"`
}

// PodSecurityDefaults are the level of the Pod Security Standards for each mode, and the minor whose standards they are.
// The API server writes kube-apiserver's own defaults, privileged and latest, into the fields that are left out.
type PodSecurityDefaults struct {
	// enforce is the level below which a pod is refused.
	// +optional
	// +kubebuilder:default=privileged
	Enforce PodSecurityLevel `json:"enforce,omitempty"`

	// enforceVersion is the minor whose standards enforce holds pods to.
	// +optional
	// +kubebuilder:default=latest
	EnforceVersion PodSecurityVersion `json:"enforceVersion,omitempty"`

	// audit is the level below which the audit log's event of a pod or a workload says so.
	// +optional
	// +kubebuilder:default=privileged
	Audit PodSecurityLevel `json:"audit,omitempty"`

	// auditVersion is the minor whose standards audit holds pods to.
	// +optional
	// +kubebuilder:default=latest
	AuditVersion PodSecurityVersion `json:"auditVersion,omitempty"`

	// warn is the level below which whoever writes a pod or a workload gets a warning.
	// +optional
	// +kubebuilder:default=privileged
	Warn PodSecurityLevel `json:"warn,omitempty"`

	// warnVersion is the minor whose standards warn holds pods to.
	// +optional
	// +kubebuilder:default=latest
	WarnVersion PodSecurityVersion `json:"warnVersion,omitempty"`
}

// PodSecurityLevel is a level of the Pod Security Standards: privileged takes every pod, baseline none with a known way to more privileges, and restricted only pods that follow today's hardening.
// +kubebuilder:validation:Enum=privileged;baseline;restricted
type PodSecurityLevel string

// PodSecurityVersion is a Kubernetes minor such as v1.38, or latest, the API server's own.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=6
// +kubebuilder:validation:XValidation:rule="self.matches('^(latest|v1[.](0|[1-9][0-9]*))$')",message="must be latest or a minor such as v1.38"
type PodSecurityVersion string

// PodSecurityExemptions name pods by who creates them, by their namespace and by their RuntimeClass.
// +kubebuilder:validation:MinProperties=1
type PodSecurityExemptions struct {
	// usernames are the users whose own requests are not checked.
	// A pod that a controller creates is that controller's request, not the user's who wrote the workload.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=1024
	Usernames []string `json:"usernames,omitempty"`

	// namespaces are the namespaces whose pods are not checked, kube-system beside those named.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:XValidation:rule="!format.dns1123Label().validate(self).hasValue()",message="must be the name of a namespace"
	Namespaces []string `json:"namespaces,omitempty"`

	// runtimeClasses are the RuntimeClasses whose pods are not checked.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=253
	// +kubebuilder:validation:items:XValidation:rule="!format.dns1123Subdomain().validate(self).hasValue()",message="must be the name of a RuntimeClass"
	RuntimeClasses []string `json:"runtimeClasses,omitempty"`
}
