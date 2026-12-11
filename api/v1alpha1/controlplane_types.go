// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ControlPlane is one tenant cluster's control plane: an API server with its
// konnectivity server, a controller manager, a scheduler and a datastore,
// running as pods in this namespace.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cp
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 32 && self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="the name must be a DNS-1035 label of at most 32 characters"
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=".spec.version"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=".status.endpoint.apiServer.host",priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type ControlPlane struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is the desired state of the control plane.
	// +required
	Spec ControlPlaneSpec `json:"spec,omitzero"`

	// status is what Lodia observed and did.
	// +optional
	Status ControlPlaneStatus `json:"status,omitzero"`
}

// ControlPlaneList is a list of ControlPlanes.
// +kubebuilder:object:root=true
type ControlPlaneList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ControlPlane `json:"items"`
}

// ControlPlaneSpec is what the owner of the cluster wants.
// +kubebuilder:validation:XValidation:rule="!has(self.highAvailability) || !has(self.apiServer) || !has(self.apiServer.replicas) || self.apiServer.replicas >= 2",message="highAvailability runs at least two API servers"
// +kubebuilder:validation:XValidation:rule="!has(self.apiServer) || !has(self.apiServer.advertiseAddress) || (has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host)))",message="apiServer.advertiseAddress is set only where apiserver-proxy runs: with endpoint.gateway, or with endpoint.loadBalancer unless its host is an IP address"
// +kubebuilder:validation:XValidation:rule="!has(self.apiServer) || !has(self.apiServer.advertiseAddress) || !isIP(self.apiServer.advertiseAddress) || !isCIDR(self.networking.serviceCIDRs[0]) || ip(self.apiServer.advertiseAddress).family() == cidr(self.networking.serviceCIDRs[0]).ip().family()",message="apiServer.advertiseAddress must be of the family of the first service range"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host))) || has(self.apiServer) && has(self.apiServer.advertiseAddress) || !isCIDR(self.networking.serviceCIDRs[0]) || cidr(self.networking.serviceCIDRs[0]).ip().family() == 4",message="an IPv6 first service range needs apiServer.advertiseAddress where apiserver-proxy runs, since the address has no IPv6 default"
// +kubebuilder:validation:XValidation:rule="(has(self.apiServer) && has(self.apiServer.advertiseAddress) ? [self.apiServer.advertiseAddress] : (has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host))) ? ['240.0.0.1'] : []).all(a, !isIP(a) || !(self.networking.serviceCIDRs + self.networking.podCIDRs).exists(c, isCIDR(c) && cidr(c).containsIP(a)))",message="the advertise address, apiServer.advertiseAddress or 240.0.0.1 where apiserver-proxy runs, must lie outside the service and pod ranges"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host))) || (has(self.apiServer) && has(self.apiServer.advertiseAddress) ? has(oldSelf.apiServer) && has(oldSelf.apiServer.advertiseAddress) && oldSelf.apiServer.advertiseAddress == self.apiServer.advertiseAddress : !has(oldSelf.apiServer) || !has(oldSelf.apiServer.advertiseAddress))",message="apiServer.advertiseAddress is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.apiServer) && has(self.apiServer.certSANs) ? has(oldSelf.apiServer) && has(oldSelf.apiServer.certSANs) && oldSelf.apiServer.certSANs == self.apiServer.certSANs : !has(oldSelf.apiServer) || !has(oldSelf.apiServer.certSANs)",message="apiServer.certSANs is immutable in v1alpha1"
// +kubebuilder:validation:XValidation:rule="!has(self.endpoint.loadBalancer) || !has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host) || !isCIDR(self.networking.serviceCIDRs[0]) || ip(self.endpoint.loadBalancer.host).family() == cidr(self.networking.serviceCIDRs[0]).ip().family()",message="endpoint.loadBalancer.host, an IP address, must be of the family of the first service range"
// +kubebuilder:validation:XValidation:rule="!has(self.endpoint.loadBalancer) || !has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host) || !(self.networking.serviceCIDRs + self.networking.podCIDRs).exists(c, isCIDR(c) && cidr(c).containsIP(self.endpoint.loadBalancer.host))",message="endpoint.loadBalancer.host, an IP address, must lie outside the service and pod ranges"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.loadBalancer) && has(self.endpoint.loadBalancer.konnectivity) && has(self.endpoint.loadBalancer.konnectivity.host) && isIP(self.endpoint.loadBalancer.konnectivity.host)) || self.networking.podCIDRs.exists(c, isCIDR(c) && cidr(c).ip().family() == ip(self.endpoint.loadBalancer.konnectivity.host).family())",message="endpoint.loadBalancer.konnectivity.host, an IP address, must be of the family of a pod range, which the agents dial it from"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.loadBalancer) && has(self.endpoint.loadBalancer.konnectivity) && has(self.endpoint.loadBalancer.konnectivity.host) && isIP(self.endpoint.loadBalancer.konnectivity.host)) || !(self.networking.serviceCIDRs + self.networking.podCIDRs).exists(c, isCIDR(c) && cidr(c).containsIP(self.endpoint.loadBalancer.konnectivity.host))",message="endpoint.loadBalancer.konnectivity.host, an IP address, must lie outside the service and pod ranges"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.loadBalancer) && has(self.endpoint.loadBalancer.konnectivity) && has(self.endpoint.loadBalancer.konnectivity.host) && isIP(self.endpoint.loadBalancer.konnectivity.host)) || !(has(self.apiServer) && has(self.apiServer.advertiseAddress) ? self.endpoint.loadBalancer.konnectivity.host == self.apiServer.advertiseAddress : (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host)) && self.endpoint.loadBalancer.konnectivity.host == '240.0.0.1')",message="endpoint.loadBalancer.konnectivity.host cannot be the advertise address, apiServer.advertiseAddress or 240.0.0.1 where apiserver-proxy runs, where the agents' own node answers on 6443 alone"
// +kubebuilder:validation:XValidation:rule="has(self.restoreFrom) == has(oldSelf.restoreFrom)",message="restoreFrom can be set only when the ControlPlane is created, and never removed"
// +kubebuilder:validation:XValidation:rule="has(self.datastoreClassName) == has(oldSelf.datastoreClassName) && (!has(self.datastoreClassName) || self.datastoreClassName == oldSelf.datastoreClassName)",message="datastoreClassName is immutable in v1alpha1"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') || size(self.networking.podCIDRs) == 1",message="kube-controller-manager refuses node-cidr-mask-size with two pod ranges: use node-cidr-mask-size-ipv4 and node-cidr-mask-size-ipv6"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv4') || size(self.networking.podCIDRs) != 1 || !isCIDR(self.networking.podCIDRs[0]) || cidr(self.networking.podCIDRs[0]).ip().family() == 4",message="kube-controller-manager refuses node-cidr-mask-size-ipv4 with an IPv6 pod range alone"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv6') || size(self.networking.podCIDRs) != 1 || !isCIDR(self.networking.podCIDRs[0]) || cidr(self.networking.podCIDRs[0]).ip().family() == 6",message="kube-controller-manager refuses node-cidr-mask-size-ipv6 with an IPv4 pod range alone"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') || !isCIDR(self.networking.podCIDRs[0]) || cidr(self.networking.podCIDRs[0]).ip().family() == 6 || self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] <= 32",message="node-cidr-mask-size beside an IPv4 pod range is at most 32, the length of an IPv4 address: kube-controller-manager allocates no node range from a longer mask, and says nothing"
// +kubebuilder:validation:XValidation:rule="self.networking.podCIDRs.all(c, !isCIDR(c) || (cidr(c).ip().family() == 4 ? cidr(c).prefixLength() <= (has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv4') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size-ipv4').map(a, int(a.value))[0] : has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] : 24) : cidr(c).prefixLength() <= (has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv6') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size-ipv6').map(a, int(a.value))[0] : has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] : 64) && (has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv6') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size-ipv6').map(a, int(a.value))[0] : has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] : 64) - cidr(c).prefixLength() <= 16))",message="kube-controller-manager refuses a pod range narrower than the node mask of its family, 24 for IPv4 and 64 for IPv6 unless controllerManager.extraArgs sets it, and an IPv6 range more than 16 bits wider than it"
// +kubebuilder:validation:XValidation:rule="(has(self.apiServer) && has(self.apiServer.encryption) && has(self.apiServer.encryption.provider) ? self.apiServer.encryption.provider : 'secretbox') == (has(oldSelf.apiServer) && has(oldSelf.apiServer.encryption) && has(oldSelf.apiServer.encryption.provider) ? oldSelf.apiServer.encryption.provider : 'secretbox')",message="apiServer.encryption.provider is immutable, an absent one counting as secretbox: with another provider first, an API server that has not reloaded the configuration cannot read what one that has writes"
// +kubebuilder:validation:XValidation:rule="!has(self.serviceAccount) || !has(self.serviceAccount.issuer) || !has(self.apiServer) || !has(self.apiServer.authentication) || !has(self.apiServer.authentication.jwt) || !self.apiServer.authentication.jwt.exists(a, a.issuer.url == self.serviceAccount.issuer)",message="kube-apiserver refuses a JWT issuer.url equal to serviceAccount.issuer"
// +kubebuilder:validation:XValidation:rule="has(self.serviceAccount) && (has(self.serviceAccount.issuer) || has(self.serviceAccount.discovery)) || !has(self.apiServer) || !has(self.apiServer.authentication) || !has(self.apiServer.authentication.jwt) || !self.apiServer.authentication.jwt.exists(a, a.issuer.url == 'https://kubernetes.default.svc.' + self.networking.clusterDomain)",message="kube-apiserver refuses a JWT issuer.url equal to the default ServiceAccount issuer, https://kubernetes.default.svc.<networking.clusterDomain>, which signs while serviceAccount sets neither issuer nor discovery"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.featureGates) || self.controllerManager.featureGates.all(g, has(self.apiServer) && has(self.apiServer.featureGates) && g in self.apiServer.featureGates && self.apiServer.featureGates[g] == self.controllerManager.featureGates[g])",message="controllerManager.featureGates sets a gate that apiServer.featureGates does not set to the same value: a feature needs its gate on every component it spans, and kube-apiserver serves the APIs the controller manager reads",messageExpression="'controllerManager.featureGates sets ' + self.controllerManager.featureGates.filter(g, (!has(self.apiServer) || !has(self.apiServer.featureGates) || !(g in self.apiServer.featureGates) || self.apiServer.featureGates[g] != self.controllerManager.featureGates[g]) && !self.controllerManager.featureGates.exists(h, h < g && (!has(self.apiServer) || !has(self.apiServer.featureGates) || !(h in self.apiServer.featureGates) || self.apiServer.featureGates[h] != self.controllerManager.featureGates[h])))[0] + ', which apiServer.featureGates must set to the same value: a feature needs its gate on every component it spans, and kube-apiserver serves the APIs the controller manager reads'"
// +kubebuilder:validation:XValidation:rule="!(has(self.scheduler) && has(self.scheduler.featureGates) && 'CoordinatedLeaderElection' in self.scheduler.featureGates && self.scheduler.featureGates['CoordinatedLeaderElection']) || has(self.apiServer) && has(self.apiServer.featureGates) && 'CoordinatedLeaderElection' in self.apiServer.featureGates && self.apiServer.featureGates['CoordinatedLeaderElection']",message="CoordinatedLeaderElection on the scheduler needs it on kube-apiserver too: a component with the gate only renews a Lease that kube-apiserver's election gives it, which kube-apiserver without the gate never does, so the component never leads"
// +kubebuilder:validation:XValidation:rule="!(has(self.apiServer) && has(self.apiServer.featureGates) && 'CoordinatedLeaderElection' in self.apiServer.featureGates && self.apiServer.featureGates['CoordinatedLeaderElection']) || has(self.apiServer.extraArgs) && self.apiServer.extraArgs.exists(a, a.name == 'runtime-config' && a.value.matches('(^|,)coordination[.]k8s[.]io/v1beta1=true(,|$)') && !a.value.matches('(^|,)coordination[.]k8s[.]io/v1beta1(/leasecandidates)?=false(,|$)'))",message="CoordinatedLeaderElection on kube-apiserver needs apiServer.extraArgs' runtime-config to hold coordination.k8s.io/v1beta1=true and to turn neither it nor its leasecandidates off: kube-apiserver waits for its informer of LeaseCandidates, which that group version serves, and is never ready without it"
type ControlPlaneSpec struct {
	// version is the Kubernetes version, vMAJOR.MINOR.PATCH, any patch of a
	// minor Lodia runs. The minor never decreases; Lodia upgrades one minor
	// at a time towards it.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:Pattern=`^v1\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`
	// +kubebuilder:validation:XValidation:rule="int(self.split('.')[1]) >= int(oldSelf.split('.')[1])",message="the Kubernetes minor version cannot decrease"
	Version string `json:"version,omitempty"`

	// highAvailability runs every component with more than one replica,
	// spread by FailureTolerance, and etcd with three members.
	// +optional
	HighAvailability HighAvailability `json:"highAvailability,omitzero"`

	// datastoreClassName names the DatastoreClass the tenant's own etcd is
	// built from; absent, the default class.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	DatastoreClassName string `json:"datastoreClassName,omitempty"`

	// endpoint is how nodes, people and pods reach the API server.
	// +required
	Endpoint Endpoint `json:"endpoint,omitzero"`

	// networking holds the tenant cluster's address ranges.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="networking is immutable"
	Networking Networking `json:"networking,omitzero"`

	// apiServer configures kube-apiserver.
	// +optional
	APIServer *APIServer `json:"apiServer,omitempty"`

	// controllerManager configures kube-controller-manager.
	// +optional
	ControllerManager *Component `json:"controllerManager,omitempty"`

	// scheduler configures kube-scheduler.
	// +optional
	Scheduler *Scheduler `json:"scheduler,omitempty"`

	// addons configures what Lodia runs inside the tenant cluster.
	// +optional
	Addons *Addons `json:"addons,omitempty"`

	// placement says where this control plane's pods run.
	// +optional
	Placement *Placement `json:"placement,omitempty"`

	// maintenance is when Lodia may roll changes it initiates.
	// +optional
	Maintenance *Maintenance `json:"maintenance,omitempty"`

	// health configures how Lodia protects the tenant's workloads.
	// +optional
	Health *Health `json:"health,omitempty"`

	// serviceAccount configures the tokens the API server issues.
	// +optional
	ServiceAccount *ServiceAccount `json:"serviceAccount,omitempty"`

	// restoreFrom starts the datastore from a Backup, whose source this
	// ControlPlane replaces; set only at creation.
	// +optional
	RestoreFrom RestoreFrom `json:"restoreFrom,omitzero"`

	// paused stops reconciliation; everything keeps running. In gateway mode
	// nothing renews the tunnel's client certificate meanwhile: 30 days after
	// its renewal time every pod of the tenant loses its API.
	// +optional
	Paused *bool `json:"paused,omitempty"`
}

// HighAvailability is the failure a control plane survives.
type HighAvailability struct {
	// failureTolerance is Node, replicas spread over nodes by
	// kubernetes.io/hostname, or Zone, over nodes and over zones by
	// topology.kubernetes.io/zone too. It cannot change once set, since
	// etcd's volumes stay where they were spread; highAvailability can be
	// removed.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="failureTolerance is immutable once set"
	FailureTolerance FailureTolerance `json:"failureTolerance,omitempty"`
}

// FailureTolerance is the failure domain replicas are spread across.
// +kubebuilder:validation:Enum=Node;Zone
type FailureTolerance string

// Endpoint is exactly one of Gateway, LoadBalancer and NodePort. It cannot
// change but for the load balancer's annotations and source ranges and
// konnectivity's annotations.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="[has(self.gateway), has(self.loadBalancer), has(self.nodePort)].filter(x, x).size() == 1",message="set exactly one of gateway, loadBalancer and nodePort"
// +kubebuilder:validation:XValidation:rule="[has(self.gateway), has(self.loadBalancer), has(self.nodePort)] == [has(oldSelf.gateway), has(oldSelf.loadBalancer), has(oldSelf.nodePort)] && (!has(self.gateway) || self.gateway == oldSelf.gateway) && (!has(self.loadBalancer) || [has(self.loadBalancer.host), has(self.loadBalancer.loadBalancerClass), has(self.loadBalancer.konnectivity) && has(self.loadBalancer.konnectivity.host)] == [has(oldSelf.loadBalancer.host), has(oldSelf.loadBalancer.loadBalancerClass), has(oldSelf.loadBalancer.konnectivity) && has(oldSelf.loadBalancer.konnectivity.host)] && (!has(self.loadBalancer.host) || self.loadBalancer.host == oldSelf.loadBalancer.host) && (!has(self.loadBalancer.loadBalancerClass) || self.loadBalancer.loadBalancerClass == oldSelf.loadBalancer.loadBalancerClass) && (!has(self.loadBalancer.konnectivity) || !has(self.loadBalancer.konnectivity.host) || self.loadBalancer.konnectivity.host == oldSelf.loadBalancer.konnectivity.host))",message="endpoint is immutable in v1alpha1 but for loadBalancer.annotations, loadBalancer.loadBalancerSourceRanges and loadBalancer.konnectivity.annotations"
type Endpoint struct {
	// gateway attaches routes to a shared Gateway that routes by SNI.
	// +optional
	Gateway GatewayEndpoint `json:"gateway,omitzero"`

	// loadBalancer creates a Service of type LoadBalancer for this control plane.
	// +optional
	LoadBalancer *LoadBalancerEndpoint `json:"loadBalancer,omitempty"`

	// nodePort creates a Service of type NodePort; for development.
	// +optional
	NodePort *NodePortEndpoint `json:"nodePort,omitempty"`
}

// GatewayEndpoint is a shared Gateway and the hostnames this control plane takes on it.
type GatewayEndpoint struct {
	// parentRef is the Gateway with a TLS passthrough listener.
	// +required
	ParentRef ParentReference `json:"parentRef,omitzero"`

	// hostnames are the names routed to this control plane.
	// +required
	Hostnames GatewayHostnames `json:"hostnames,omitzero"`
}

// ParentReference names a Gateway and one of its listeners.
type ParentReference struct {
	// name of the Gateway.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	// namespace of the Gateway.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`

	// sectionName is the listener's name, required since a route without it
	// lands on every listener its hostname fits.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	SectionName string `json:"sectionName,omitempty"`
}

// GatewayHostnames are the SNI names of one control plane.
// +kubebuilder:validation:XValidation:rule="self.apiServer != self.konnectivity && (!has(self.tunnel) || self.apiServer != self.tunnel && self.konnectivity != self.tunnel)",message="apiServer, konnectivity and tunnel must be three different hostnames"
type GatewayHostnames struct {
	// apiServer is the public API hostname.
	// +required
	APIServer Hostname `json:"apiServer,omitempty"`

	// konnectivity is where konnectivity agents connect.
	// +required
	Konnectivity Hostname `json:"konnectivity,omitempty"`

	// tunnel is the hostname apiserver-proxy on every node dials, inside
	// TLS, for the tenant's pods to reach their API server.
	// +required
	Tunnel Hostname `json:"tunnel,omitempty"`
}

// LoadBalancerEndpoint configures the control plane's LoadBalancer Service.
type LoadBalancerEndpoint struct {
	// host is the address this tenant is reached at, which the platform owns
	// and points at its load balancer; absent, the load balancer's own. The
	// tenant's pods reach an IP address directly and a name through
	// apiserver-proxy.
	// +optional
	Host EndpointHost `json:"host,omitempty"`

	// loadBalancerClass is the Service's loadBalancerClass.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	LoadBalancerClass string `json:"loadBalancerClass,omitempty"`

	// loadBalancerSourceRanges limit who may connect.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	LoadBalancerSourceRanges []CIDR `json:"loadBalancerSourceRanges,omitempty"`

	// annotations are added to the Service, and not to konnectivity's.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	Annotations map[string]string `json:"annotations,omitempty"`

	// konnectivity configures the load balancer of konnectivity's own
	// Service, <ControlPlane>-konnectivity, which the agents dial; its
	// loadBalancerClass and loadBalancerSourceRanges are the ones above.
	// +optional
	Konnectivity *KonnectivityLoadBalancer `json:"konnectivity,omitempty"`
}

// KonnectivityLoadBalancer configures konnectivity's load balancer.
type KonnectivityLoadBalancer struct {
	// host is the address the agents dial, which the platform owns and
	// points at konnectivity's load balancer, host above where both share
	// an address; absent, the load balancer's own, and the endpoint waits
	// for it.
	// +optional
	Host EndpointHost `json:"host,omitempty"`

	// annotations are added to konnectivity's Service.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	Annotations map[string]string `json:"annotations,omitempty"`
}

// EndpointHost is an IP address, unicast, neither loopback nor link-local, in
// canonical form, or a lowercase DNS name.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=253
// +kubebuilder:validation:XValidation:rule="isIP(self) && ip.isCanonical(self) && ip(self).isGlobalUnicast() || self.matches('^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?([.][a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$') && !self.matches('^[0-9.]+$')",message="must be a unicast IP address in canonical form, neither loopback nor link-local, or a lowercase DNS name"
type EndpointHost string

// NodePortEndpoint has no settings yet.
type NodePortEndpoint struct{}

// Networking holds the tenant cluster's address ranges.
type Networking struct {
	// serviceCIDRs are the ranges Services get addresses from; the first
	// address of the first range is the kubernetes Service, the tenth CoreDNS.
	// +required
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	ServiceCIDRs []CIDR `json:"serviceCIDRs,omitempty"`

	// podCIDRs are the ranges node CIDRs are allocated from.
	// +required
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	PodCIDRs []CIDR `json:"podCIDRs,omitempty"`

	// clusterDomain is the cluster's DNS domain.
	// +optional
	// +kubebuilder:default=cluster.local
	ClusterDomain Hostname `json:"clusterDomain,omitempty"`
}

// APIServer configures kube-apiserver.
type APIServer struct {
	// replicas of the API server; 1 by default, 2 with high availability.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=5
	Replicas int32 `json:"replicas,omitempty"`

	// certSANs are extra names on the API server's serving certificate.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	CertSANs []Hostname `json:"certSANs,omitempty"`

	// advertiseAddress is the address apiserver-proxy owns on every node,
	// which it does in gateway mode and in loadBalancer mode unless
	// endpoint.loadBalancer.host is an IP address, and is set nowhere else:
	// 240.0.0.1 by default when the first service range is IPv4, and required
	// when it is IPv6. It cannot change.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=45
	// +kubebuilder:validation:XValidation:rule="isIP(self) && ip.isCanonical(self) && ip(self).isGlobalUnicast()",message="must be a unicast IP address in canonical form, neither loopback nor link-local"
	AdvertiseAddress string `json:"advertiseAddress,omitempty"`

	// authentication configures structured authentication; the anonymous
	// section is Lodia's.
	// +optional
	Authentication *Authentication `json:"authentication,omitempty"`

	// audit records the API server's requests by its policy to the log of the
	// container audit of each of its pods; absent, nothing is recorded.
	// +optional
	Audit Audit `json:"audit,omitzero"`

	// encryption configures encryption of Secrets at rest; its provider
	// cannot change, an absent one counting as secretbox.
	// +optional
	Encryption *Encryption `json:"encryption,omitempty"`

	// extraArgs are flags passed to kube-apiserver, each under its name as
	// kube-apiserver spells it. The schema refuses the flags Lodia sets; those
	// whose defaults it relies on; the flags that conflict with one Lodia
	// sets; those that name a file, which no tenant can put in the pod, or act
	// only with one; every audit flag, since Lodia renders audit from audit
	// above; debug-socket-path, which writes to the pod's filesystem,
	// whose root is read-only; the mixed-version proxy's, which would reach every
	// replica at the one address Lodia advertises for all of them; help, which
	// ends the process; and version, which ends it or, given as vX.Y.Z, sets
	// the version it reports while it runs on. It checks the values of
	// api-audiences, disable-admission-plugins,
	// service-account-max-token-expiration, event-ttl and runtime-config.
	// Every other flag and value is passed as
	// written, and a flag or a value kube-apiserver refuses makes it exit,
	// which APIServerReady names by its code and reason, the error in the
	// container's log. enable-admission-plugins and api-audiences merge: their
	// entries follow Lodia's, NodeRestriction and
	// https://kubernetes.default.svc.<networking.clusterDomain>, and each entry of
	// api-audiences becomes an audience of every token asked for without
	// audiences.
	// featureGates sets feature-gates.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name.matches('^[a-z0-9]+(-[a-z0-9]+)*$'))",message="a name must be a flag's name as the component spells it: lowercase letters and digits in words joined by single dashes"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['advertise-address', 'allow-privileged', 'authentication-config', 'authorization-mode', 'client-ca-file', 'egress-selector-config-file', 'enable-bootstrap-token-auth', 'encryption-provider-config', 'encryption-provider-config-automatic-reload', 'endpoint-reconciler-type', 'etcd-cafile', 'etcd-certfile', 'etcd-keyfile', 'etcd-servers', 'feature-gates', 'goaway-chance', 'kubelet-client-certificate', 'kubelet-client-key', 'kubelet-preferred-address-types', 'profiling', 'proxy-client-cert-file', 'proxy-client-key-file', 'requestheader-allowed-names', 'requestheader-client-ca-file', 'requestheader-extra-headers-prefix', 'requestheader-group-headers', 'requestheader-username-headers', 'secure-port', 'service-account-issuer', 'service-account-jwks-uri', 'service-account-signing-endpoint', 'service-cluster-ip-range', 'shutdown-delay-duration', 'shutdown-watch-termination-grace-period', 'tls-cert-file', 'tls-private-key-file'])",message="Lodia sets this flag"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['bind-address', 'emulated-version', 'emulation-forward-compatible', 'enable-logs-handler', 'etcd-prefix', 'etcd-servers-overrides', 'min-compatibility-version', 'request-timeout', 'runtime-config-emulation-forward-compatible', 'shutdown-send-retry-after'])",message="Lodia relies on this flag's default"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['admission-control', 'anonymous-auth', 'apiserver-count', 'authorization-config', 'authorization-policy-file', 'authorization-webhook-cache-authorized-ttl', 'authorization-webhook-cache-unauthorized-ttl', 'authorization-webhook-config-file', 'authorization-webhook-version', 'cert-dir', 'contention-profiling', 'service-account-key-file', 'service-account-signing-key-file'] || a.name.startsWith('oidc-'))",message="this flag conflicts with one Lodia sets"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name == 'debug-socket-path')",message="this flag has the component write to its filesystem, whose root is read-only, and the pod holds no volume for it"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['admission-control-config-file', 'allow-metric-labels-manifest', 'kubelet-certificate-authority', 'tls-sni-cert-key', 'token-auth-file', 'tracing-config-file'] || a.name.startsWith('authentication-token-webhook-'))",message="this flag names a file, or acts only with one, and the pod holds no file a tenant chooses"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name.startsWith('audit-'))",message="Lodia renders audit from spec.apiServer.audit, and offers no other audit flag"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['peer-advertise-ip', 'peer-advertise-port', 'peer-ca-file'])",message="the mixed-version proxy would reach every replica of the API server at the one address Lodia advertises for all of them"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['help', 'version'])",message="this flag makes the component exit, or report another version than the one it runs"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'disable-admission-plugins' || a.value.matches('^[A-Za-z0-9]+(,[A-Za-z0-9]+)*$'))",message="disable-admission-plugins is plugin names of letters and digits joined by commas, and nothing else, since kube-apiserver reads it as CSV"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'disable-admission-plugins' || !a.value.matches('(^|,)NodeRestriction(,|$)'))",message="disable-admission-plugins cannot name NodeRestriction, which Lodia enables"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'api-audiences' || a.value.matches(r'^[^,\\x22\\s]+(,[^,\\x22\\s]+)*$'))",message="api-audiences is audiences joined by commas, none empty and none holding a quote or a blank, since kube-apiserver reads it as CSV"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'service-account-max-token-expiration' || size(a.value) > 0 && a.value.matches('^([1-9][0-9]*h)?([1-9]m|[1-5][0-9]m)?([1-9]s|[1-5][0-9]s)?$'))",message="service-account-max-token-expiration is a duration as Go prints it, without its zero units: hours, then minutes and seconds under 60, as 720h or 1h30m"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'service-account-max-token-expiration' || duration(a.value) >= duration('1h') && duration(a.value) <= duration('8760h'))",message="kube-apiserver refuses a service-account-max-token-expiration other than 0 under 1h, and one above 8760h, the longest token lodia-signer signs; 0 means 8760h, so leave the flag out instead"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'event-ttl' || a.value.matches('^[-+]?(0|(([0-9]+([.][0-9]*)?|[.][0-9]+)(ns|us|µs|μs|ms|s|m|h))+)$'))",message="event-ttl is a duration as Go's time.ParseDuration reads it, such as 1h30m0s or 3600s"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'event-ttl' || duration(a.value) >= duration('1h'))",message="event-ttl is at least 1h, kube-apiserver's default: with 0 Events never expire and fill the tenant's etcd to its quota, and an Event's lease that expires during a restore through deltas aborts it or drops a write (etcd-backup-restore#1045, #1046)"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'runtime-config' || a.value.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?(/[a-z0-9]([-a-z0-9.]*[a-z0-9])?){0,2}=(true|false)(,[a-z0-9]([-a-z0-9.]*[a-z0-9])?(/[a-z0-9]([-a-z0-9.]*[a-z0-9])?){0,2}=(true|false))*$'))",message="runtime-config is pairs of an API or api/all, api/ga, api/beta or api/alpha and true or false, joined by commas, and nothing else, since kube-apiserver trims spaces and reads an empty value, 1 and t as true"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'runtime-config' || !a.value.matches('(^|,)(api/(all|ga)|((api/)?v1|(apps|rbac[.]authorization[.]k8s[.]io|discovery[.]k8s[.]io|coordination[.]k8s[.]io|certificates[.]k8s[.]io|authentication[.]k8s[.]io|authorization[.]k8s[.]io|apiregistration[.]k8s[.]io)/v1)(/[^,=]+)?)=false(,|$)'))",message="runtime-config cannot turn off api/all, api/ga, or a group version Lodia's controllers use or a resource of one: v1, apps/v1, rbac.authorization.k8s.io/v1, discovery.k8s.io/v1, coordination.k8s.io/v1, certificates.k8s.io/v1, authentication.k8s.io/v1, authorization.k8s.io/v1 and apiregistration.k8s.io/v1"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'runtime-config' || !a.value.matches('(^|,)(admissionregistration[.]k8s[.]io|apiextensions[.]k8s[.]io|networking[.]k8s[.]io|node[.]k8s[.]io|resource[.]k8s[.]io|scheduling[.]k8s[.]io|storage[.]k8s[.]io)/v1(/[^,=]+)?=false(,|$)'))",message="runtime-config cannot turn off a group version kube-apiserver needs to become ready, or a resource of one: admissionregistration.k8s.io/v1, apiextensions.k8s.io/v1, networking.k8s.io/v1, node.k8s.io/v1, resource.k8s.io/v1, scheduling.k8s.io/v1 and storage.k8s.io/v1"
	ExtraArgs []Arg `json:"extraArgs,omitempty"`

	// featureGates are passed to kube-apiserver, each under its gate's bare
	// name.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="!('ExternalServiceAccountTokenSigner' in self) || self['ExternalServiceAccountTokenSigner']",message="kube-apiserver refuses service-account-signing-endpoint, which Lodia sets, without ExternalServiceAccountTokenSigner"
	// +kubebuilder:validation:XValidation:rule="!('StructuredAuthenticationConfigurationEgressSelector' in self) || self['StructuredAuthenticationConfigurationEgressSelector']",message="kube-apiserver refuses the egressSelectorType Lodia renders for an authenticator on cluster without StructuredAuthenticationConfigurationEgressSelector"
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Z][A-Za-z0-9]*$'))",message="a key must be a gate's bare name, a capital letter then letters and digits, with no component prefix and no spaces: the component reads kube:<gate> and a name with spaces around it as the gate, which the rules that name a gate would miss"
	// +kubebuilder:validation:XValidation:rule="!('AllAlpha' in self) && !('AllBeta' in self)",message="AllAlpha and AllBeta are refused, true or false: each sets every alpha or beta gate the map does not name, a set that changes with every minor, true turning on gates that need an API kube-apiserver does not serve by default and AllBeta: false turning off those on by default; name each gate instead"
	FeatureGates map[string]bool `json:"featureGates,omitempty"`

	// resources merge by name over the operator's defaults.resources for
	// the component's container.
	// +optional
	Resources *Resources `json:"resources,omitempty"`
}

// Encryption is how Secrets are encrypted in the datastore.
type Encryption struct {
	// provider is identity, secretbox or aescbc.
	// +optional
	// +kubebuilder:default=secretbox
	Provider EncryptionProvider `json:"provider,omitempty"`
}

// EncryptionProvider is an encryption at rest provider.
// +kubebuilder:validation:Enum=identity;secretbox;aescbc
type EncryptionProvider string

// Arg is a flag of a component and its value.
type Arg struct {
	// name is the flag's name as the component spells it, without its dashes.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Name string `json:"name,omitempty"`

	// value is the flag's value, passed as written.
	// +required
	Value *FlagValue `json:"value,omitempty"`
}

// FlagValue is a flag's value as a component reads it.
// +kubebuilder:validation:MaxLength=2048
type FlagValue string

// Component configures kube-controller-manager.
type Component struct {
	// extraArgs are flags passed to the component, each under its name as the
	// component spells it. The schema refuses the flags Lodia sets; those
	// whose defaults it relies on; the flags that conflict with one Lodia
	// sets; those that name a file, which no tenant can put in the pod;
	// cert-dir and enable-hostpath-provisioner, which write to the pod's
	// filesystem, whose root is read-only; help, which ends the process; and
	// version, which ends it or, given as vX.Y.Z, sets the version it reports
	// while it runs on. It checks the values of the node mask sizes, of
	// controllers and of cluster-signing-duration. Every other flag and value is
	// passed as written, and a flag or a value the component refuses makes it
	// exit, which APIServerReady names by its code and reason, the error in
	// the container's log. controllers merges: its entries follow Lodia's, and
	// may turn off csrapproving, the approver of kubelet client certificates:
	// with it off, a kubelet client certificate, a new node's or a renewal, is
	// approved only by a subject the tenant's RBAC lets approve one, the
	// platform's approver or a cluster-admin of the tenant, and the controller
	// manager signs what either approves. cluster-signing-duration is how long
	// the controller manager signs kubelet client certificates for, 720h
	// without it, and a platform may only shorten it, to 10m at the least.
	// featureGates sets feature-gates.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name.matches('^[a-z0-9]+(-[a-z0-9]+)*$'))",message="a name must be a flag's name as the component spells it: lowercase letters and digits in words joined by single dashes"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['allocate-node-cidrs', 'authentication-kubeconfig', 'authorization-kubeconfig', 'bind-address', 'client-ca-file', 'cluster-cidr', 'cluster-name', 'cluster-signing-kubelet-client-cert-file', 'cluster-signing-kubelet-client-key-file', 'feature-gates', 'kubeconfig', 'leader-elect', 'leader-elect-lease-duration', 'leader-elect-renew-deadline', 'leader-elect-resource-lock', 'leader-elect-resource-name', 'leader-elect-resource-namespace', 'leader-elect-retry-period', 'node-monitor-grace-period', 'node-monitor-period', 'requestheader-client-ca-file', 'root-ca-file', 'service-cluster-ip-range', 'use-service-account-credentials'])",message="Lodia sets this flag"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['authorization-always-allow-paths', 'cidr-allocator-type', 'emulated-version', 'min-compatibility-version', 'secure-port'])",message="Lodia relies on this flag's default"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['cluster-signing-cert-file', 'cluster-signing-key-file', 'master', 'service-account-private-key-file'])",message="this flag conflicts with one Lodia sets"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['allow-metric-labels-manifest', 'cloud-config', 'cluster-signing-kube-apiserver-client-cert-file', 'cluster-signing-kube-apiserver-client-key-file', 'cluster-signing-kubelet-serving-cert-file', 'cluster-signing-kubelet-serving-key-file', 'cluster-signing-legacy-unknown-cert-file', 'cluster-signing-legacy-unknown-key-file', 'leader-migration-config', 'pv-recycler-pod-template-filepath-hostpath', 'pv-recycler-pod-template-filepath-nfs', 'tls-cert-file', 'tls-private-key-file', 'tls-sni-cert-key'])",message="this flag names a file, and the pod holds no file a tenant chooses"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['cert-dir', 'enable-hostpath-provisioner'])",message="this flag has the component write to its filesystem, whose root is read-only, and the pod holds no volume for it"
	// +kubebuilder:validation:XValidation:rule="self.all(a, !(a.name in ['node-cidr-mask-size', 'node-cidr-mask-size-ipv4', 'node-cidr-mask-size-ipv6']) || a.value.matches('^[1-9][0-9]*$'))",message="a node mask size is a positive decimal number without a sign or a leading zero, since kube-controller-manager reads 024 as octal and 0 as unset"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'node-cidr-mask-size-ipv4' || int(a.value) <= 32)",message="node-cidr-mask-size-ipv4 is at most 32, the length of an IPv4 address: kube-controller-manager allocates no node range from a longer mask, and says nothing"
	// +kubebuilder:validation:XValidation:rule="self.all(a, !(a.name in ['node-cidr-mask-size', 'node-cidr-mask-size-ipv6']) || int(a.value) <= 128)",message="a node mask size is at most 128, the length of an IPv6 address: kube-controller-manager allocates no node range from a longer mask, and says nothing"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['help', 'version'])",message="this flag makes the component exit, or report another version than the one it runs"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'controllers' || a.value.matches('^([*]|-?[a-z0-9]+(-[a-z0-9]+)*)(,([*]|-?[a-z0-9]+(-[a-z0-9]+)*))*$'))",message="controllers is names of controllers, each perhaps after a dash, or *, joined by commas, and nothing else, since kube-controller-manager reads it as CSV"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'controllers' || !a.value.matches('(^|,)-(certificatesigningrequest-signing-controller|csrsigning|bootstrap-signer-controller|bootstrapsigner|token-cleaner-controller|tokencleaner|root-ca-certificate-publisher-controller|root-ca-cert-publisher)(,|$)'))",message="controllers cannot turn off a controller nodes join by: the CSR signer, the bootstrap signer, the token cleaner and the root CA publisher"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'cluster-signing-duration' || a.value.matches('^[-+]?(0|(([0-9]+([.][0-9]*)?|[.][0-9]+)(ns|us|µs|μs|ms|s|m|h))+)$') && duration(a.value) >= duration('10m') && duration(a.value) <= duration('720h'))",message="cluster-signing-duration is a duration as Go's time.ParseDuration reads it, at least 10m, the least certificates.k8s.io/v1 takes for a CSR's expirationSeconds, and at most 720h, the 30 days Lodia signs kubelet client certificates for without it"
	ExtraArgs []Arg `json:"extraArgs,omitempty"`

	// featureGates are passed to the component, each under its gate's bare
	// name and set to the same value in apiServer.featureGates.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Z][A-Za-z0-9]*$'))",message="a key must be a gate's bare name, a capital letter then letters and digits, with no component prefix and no spaces: the component reads kube:<gate> and a name with spaces around it as the gate, which the rules that name a gate would miss"
	// +kubebuilder:validation:XValidation:rule="!('AllAlpha' in self) && !('AllBeta' in self)",message="AllAlpha and AllBeta are refused, true or false: each sets every alpha or beta gate the map does not name, a set that changes with every minor, true turning on gates that need an API kube-apiserver does not serve by default and AllBeta: false turning off those on by default; name each gate instead"
	FeatureGates map[string]bool `json:"featureGates,omitempty"`

	// resources merge by name over the operator's defaults.resources for
	// the component's container.
	// +optional
	Resources *Resources `json:"resources,omitempty"`
}

// Scheduler configures kube-scheduler.
type Scheduler struct {
	// extraArgs are flags passed to kube-scheduler, each under its name as
	// kube-scheduler spells it. The schema refuses the flags Lodia sets, config
	// among them; those whose defaults it relies on; the flags that conflict
	// with one Lodia sets; kubeconfig, profiling, contention-profiling,
	// kube-api-qps, kube-api-burst and kube-api-content-type, which
	// kube-scheduler ignores beside the configuration file Lodia passes, so its
	// client keeps its defaults and profiling stays on; those that name a file,
	// which no tenant can put in the pod; cert-dir, which writes to the pod's
	// filesystem, whose root is read-only; help and write-config-to, which end
	// the process; and version, which ends it or, given as vX.Y.Z, sets the
	// version it reports while it runs on. Every other flag and value is passed
	// as written, and a flag or a value kube-scheduler refuses makes it exit,
	// which APIServerReady names. featureGates sets feature-gates.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name.matches('^[a-z0-9]+(-[a-z0-9]+)*$'))",message="a name must be a flag's name as the component spells it: lowercase letters and digits in words joined by single dashes"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['authentication-kubeconfig', 'authorization-kubeconfig', 'bind-address', 'config', 'feature-gates', 'leader-elect', 'leader-elect-resource-lock', 'leader-elect-resource-name', 'leader-elect-resource-namespace'])",message="Lodia sets this flag"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['authorization-always-allow-paths', 'emulated-version', 'min-compatibility-version', 'secure-port'])",message="Lodia relies on this flag's default"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name == 'master')",message="this flag conflicts with one Lodia sets"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['contention-profiling', 'kube-api-burst', 'kube-api-content-type', 'kube-api-qps', 'kubeconfig', 'profiling'])",message="kube-scheduler ignores this flag beside the configuration file Lodia passes"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['allow-metric-labels-manifest', 'client-ca-file', 'requestheader-client-ca-file', 'tls-cert-file', 'tls-private-key-file', 'tls-sni-cert-key'])",message="this flag names a file, and the pod holds no file a tenant chooses"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name == 'cert-dir')",message="this flag has the component write to its filesystem, whose root is read-only, and the pod holds no volume for it"
	// +kubebuilder:validation:XValidation:rule="!self.exists(a, a.name in ['help', 'version', 'write-config-to'])",message="this flag makes the component exit, or report another version than the one it runs"
	ExtraArgs []Arg `json:"extraArgs,omitempty"`

	// featureGates are passed to kube-scheduler, each under its gate's bare
	// name.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Z][A-Za-z0-9]*$'))",message="a key must be a gate's bare name, a capital letter then letters and digits, with no component prefix and no spaces: the component reads kube:<gate> and a name with spaces around it as the gate, which the rules that name a gate would miss"
	// +kubebuilder:validation:XValidation:rule="!('AllAlpha' in self) && !('AllBeta' in self)",message="AllAlpha and AllBeta are refused, true or false: each sets every alpha or beta gate the map does not name, a set that changes with every minor, true turning on gates that need an API kube-apiserver does not serve by default and AllBeta: false turning off those on by default; name each gate instead"
	FeatureGates map[string]bool `json:"featureGates,omitempty"`

	// resources merge by name over the operator's defaults.resources for
	// the component's container.
	// +optional
	Resources *Resources `json:"resources,omitempty"`

	// nodeResourcesFit configures the plugin of that name on the default
	// profile, the one of the pods that name no scheduler. A change rolls the
	// scheduler's pods, and no other component's.
	// +optional
	NodeResourcesFit NodeResourcesFit `json:"nodeResourcesFit,omitzero"`
}

// Addons are the components Lodia runs inside the tenant cluster.
type Addons struct {
	// konnectivity configures the tunnel between the control plane and the nodes.
	// +optional
	Konnectivity *Konnectivity `json:"konnectivity,omitempty"`

	// kubeProxy configures kube-proxy.
	// +optional
	KubeProxy *KubeProxy `json:"kubeProxy,omitempty"`

	// coreDNS configures cluster DNS.
	// +optional
	CoreDNS *CoreDNS `json:"coreDNS,omitempty"`
}

// Konnectivity configures konnectivity-server and its agents.
type Konnectivity struct {
	// version pins the konnectivity version across a Kubernetes upgrade;
	// absent follows the version table.
	// +optional
	// +kubebuilder:validation:Pattern=`^v0\.[0-9]+\.[0-9]+$`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule="!self.matches('^v0[.][0-9]+[.][0-9]+$') || int(self.split('.')[1]) >= 34",message="konnectivity is at least v0.34.0: an earlier release either exits on --lease-namespace or serves no ready backends for the API server's gate to count"
	Version string `json:"version,omitempty"`

	// agent configures the agents in the tenant.
	// +optional
	Agent *KonnectivityAgent `json:"agent,omitempty"`
}

// KonnectivityAgent configures how agents run.
type KonnectivityAgent struct {
	// mode is DaemonSet, an agent per node, or Deployment.
	// +optional
	// +kubebuilder:default=DaemonSet
	Mode AgentMode `json:"mode,omitempty"`

	// replicas of the Deployment mode.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	Replicas int32 `json:"replicas,omitempty"`
}

// AgentMode is how konnectivity agents run.
// +kubebuilder:validation:Enum=DaemonSet;Deployment
type AgentMode string

// KubeProxy configures kube-proxy.
type KubeProxy struct {
	// enabled is false for CNIs that replace kube-proxy.
	// +optional
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`

	// mode is iptables, nftables or ipvs.
	// +optional
	// +kubebuilder:default=iptables
	Mode ProxyMode `json:"mode,omitempty"`

	// healthzBindAddress is the IP address and the port kube-proxy serves its
	// health check on, as kube-proxy takes them, an IPv6 address in brackets:
	// beyond loopback for cloud load balancers; 127.0.0.1:10256 by default.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=53
	// +kubebuilder:validation:XValidation:rule="self.matches('^([^][:]+|[[][^][]+[]]):[1-9][0-9]{0,4}$') && isIP(self.startsWith('[') ? self.substring(1, self.lastIndexOf(']')) : self.substring(0, self.lastIndexOf(':'))) && int(self.substring(self.lastIndexOf(':') + 1)) <= 65535",message="must be an IP address and a port, an IPv6 address in brackets, as kube-proxy takes them: 0.0.0.0:10256 or [::]:10256"
	HealthzBindAddress string `json:"healthzBindAddress,omitempty"`

	// conntrack configures kube-proxy's connection tracking.
	// +optional
	Conntrack *KubeProxyConntrack `json:"conntrack,omitempty"`
}

// KubeProxyConntrack is kube-proxy's conntrack configuration.
type KubeProxyConntrack struct {
	// maxPerCore is kube-proxy's conntrack.maxPerCore, the connections tracked
	// per CPU core; 0 leaves the node's nf_conntrack_max as it is. Unset
	// means kube-proxy's default.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxPerCore *int32 `json:"maxPerCore,omitempty"`
}

// ProxyMode is kube-proxy's mode.
// +kubebuilder:validation:Enum=iptables;nftables;ipvs
type ProxyMode string

// CoreDNS configures cluster DNS.
type CoreDNS struct {
	// enabled is false when the tenant brings its own DNS.
	// +optional
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`

	// replicas of CoreDNS.
	// +optional
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	Replicas int32 `json:"replicas,omitempty"`
}

// Placement says where pods run, as pod validation takes it.
type Placement struct {
	// nodeSelector for every pod: label names and values.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) <= 317 && k.matches('^([a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]$') && (k.contains('/') ? size(k.split('/')[0]) <= 253 && size(k.split('/')[1]) <= 63 : size(k) <= 63))",message="a key must be a label's name: at most 63 alphanumerics, dashes, underscores and dots that begin and end with an alphanumeric, after a lowercase DNS subdomain of at most 253 characters and a slash"
	NodeSelector map[string]LabelValue `json:"nodeSelector,omitempty"`

	// tolerations for every pod.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	Tolerations []Toleration `json:"tolerations,omitempty"`

	// priorityClassName for every pod, a lowercase DNS subdomain.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$')",message="must be a lowercase DNS subdomain"
	PriorityClassName string `json:"priorityClassName,omitempty"`
}

// PodNodeSelector is p's node selector as a pod takes it.
func (p *Placement) PodNodeSelector() map[string]string {
	if len(p.NodeSelector) == 0 {
		return nil
	}
	out := make(map[string]string, len(p.NodeSelector))
	for k, v := range p.NodeSelector {
		out[k] = string(v)
	}
	return out
}

// PodTolerations are p's tolerations as a pod takes them.
func (p *Placement) PodTolerations() []corev1.Toleration {
	var out []corev1.Toleration
	for _, t := range p.Tolerations {
		toleration := corev1.Toleration{Key: t.Key, Operator: t.Operator, Value: string(t.Value), Effect: t.Effect}
		if t.TolerationSeconds != nil {
			toleration.TolerationSeconds = new(*t.TolerationSeconds)
		}
		out = append(out, toleration)
	}
	return out
}

// Maintenance is when Lodia may roll the changes it initiates.
type Maintenance struct {
	// timeWindow is the daily maintenance window; without one, any time.
	// +optional
	TimeWindow MaintenanceWindow `json:"timeWindow,omitzero"`

	// autoUpdate opts into updates Lodia applies in the window.
	// +optional
	AutoUpdate *AutoUpdate `json:"autoUpdate,omitempty"`
}

// MaintenanceWindow is daily, from Begin up to End in its time zone; it
// crosses midnight when End is before Begin.
// +kubebuilder:validation:XValidation:rule="self.begin != self.end",message="begin and end must differ"
type MaintenanceWindow struct {
	// begin is HH:MM.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	Begin string `json:"begin,omitempty"`

	// end is HH:MM.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	End string `json:"end,omitempty"`

	// timeZone is an IANA time zone; UTC by default. One the operator's
	// embedded zone database lacks is TimeZoneUnsupported.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	TimeZone string `json:"timeZone,omitempty"`
}

// AutoUpdate lists the updates Lodia applies on its own.
type AutoUpdate struct {
	// kubernetesVersion moves to the newest patch of the running minor that
	// the operator's version table names, in the window.
	// +optional
	KubernetesVersion *bool `json:"kubernetesVersion,omitempty"`
}

// Health configures the protection of the tenant's workloads.
type Health struct {
	// holdControllerManager holds the controller manager's leader lease while
	// most nodes cannot reach the API, so nothing evicts their pods.
	// +optional
	// +kubebuilder:default=true
	HoldControllerManager *bool `json:"holdControllerManager,omitempty"`
}

// ServiceAccount configures ServiceAccount tokens.
// +kubebuilder:validation:XValidation:rule="!has(self.issuer) || !has(self.discovery)",message="set at most one of issuer and discovery: discovery: Public makes the issuer the operator's discovery URL with this ControlPlane's UID"
type ServiceAccount struct {
	// issuer is the tokens' issuer and the OIDC discovery URL, for a platform
	// that serves the discovery documents itself;
	// https://kubernetes.default.svc.<networking.clusterDomain> by default. A
	// change takes two rollouts of the API server, and the issuer it replaces
	// stays accepted for 8784 hours (status.serviceAccount.issuers). It is an
	// https URL with a host that Go's url package parses, without a user, a
	// query or a fragment: kube-apiserver exits on an issuer that does not
	// parse, its discovery refuses a query or a fragment, and a URL that
	// carries credentials is no identity to register.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.matches('^https://([^]/?#@:[]+|[[][^][/?#@]+[]])(:[0-9]*)?(/[^?#]*)?$') && isURL(self)",message="must be an https URL without a user, a query or a fragment"
	Issuer string `json:"issuer,omitempty"`

	// discovery Public makes the issuer the operator's discovery URL with this
	// ControlPlane's UID as its last segment, <discovery.url>/<metadata.uid>,
	// whose discovery document and key set the operator publishes to anyone.
	// While the operator has no discovery URL, the API server keeps signing
	// with the issuer it has, and APIServerReady says why
	// (DiscoveryUnsupported).
	// +optional
	Discovery ServiceAccountDiscovery `json:"discovery,omitempty"`
}

// ServiceAccountDiscovery is who serves a ControlPlane's ServiceAccount
// issuer discovery to the world: Public, the operator.
// +kubebuilder:validation:Enum=Public
type ServiceAccountDiscovery string

// ServiceAccountDiscoveryPublic has the operator publish the issuer's
// discovery documents.
const ServiceAccountDiscoveryPublic ServiceAccountDiscovery = "Public"

// RestoreFrom names the Backup a new control plane starts from. The
// ControlPlane serves the Backup's data from the start, but runs no
// controller manager until it is released and no ControlPlane with the
// Backup's source UID exists in the namespace.
type RestoreFrom struct {
	// backupRef names a Backup in the ControlPlane's namespace, never another
	// tenant's.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="restoreFrom.backupRef is immutable"
	BackupRef LocalReference `json:"backupRef,omitzero"`

	// release is Pending until the owner has made sure nothing outside the
	// cluster acts on the restored objects, then Released, for good.
	// +optional
	// +kubebuilder:default=Pending
	// +kubebuilder:validation:XValidation:rule="self == oldSelf || oldSelf == 'Pending'",message="restoreFrom.release moves only from Pending to Released"
	Release RestoreRelease `json:"release,omitempty"`
}

// RestoreRelease says whether a restored control plane may run its
// controller manager.
// +kubebuilder:validation:Enum=Pending;Released
type RestoreRelease string

const (
	// RestorePending keeps the controller manager stopped.
	RestorePending RestoreRelease = "Pending"
	// RestoreReleased lets it run once the Backup's source is gone.
	RestoreReleased RestoreRelease = "Released"
)

// ControlPlaneStatus is what Lodia observed and did.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.memberRestore) || has(self.memberRestore)",message="memberRestore cannot be removed once set"
// +kubebuilder:validation:XValidation:rule="!oldSelf.?components.?apiServer.?memberRestoreDetectionTime.hasValue() || self.?components.?apiServer.?memberRestoreDetectionTime.hasValue()",message="components.apiServer.memberRestoreDetectionTime cannot be removed once set"
// +kubebuilder:validation:XValidation:rule="!oldSelf.?components.?controllerManager.?memberRestoreDetectionTime.hasValue() || self.?components.?controllerManager.?memberRestoreDetectionTime.hasValue()",message="components.controllerManager.memberRestoreDetectionTime cannot be removed once set"
// +kubebuilder:validation:XValidation:rule="!oldSelf.?components.?scheduler.?memberRestoreDetectionTime.hasValue() || self.?components.?scheduler.?memberRestoreDetectionTime.hasValue()",message="components.scheduler.memberRestoreDetectionTime cannot be removed once set"
// +kubebuilder:validation:XValidation:rule="!oldSelf.?components.?apiServer.?clientTrustReductionTime.hasValue() || self.?components.?apiServer.?clientTrustReductionTime.hasValue()",message="components.apiServer.clientTrustReductionTime cannot be removed once set"
type ControlPlaneStatus struct {
	// conditions are each written by the one controller that owns its type, and
	// Progressing and Ready by Lifecycle.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=16
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the newest generation every readiness condition
	// has been reported for.
	// +optional
	ObservedGeneration *int64 `json:"observedGeneration,omitempty"`

	// target is what Lifecycle rolls now.
	// +optional
	Target *Target `json:"target,omitempty"`

	// kubernetes is the version every component runs and the upgrade in progress.
	// +optional
	Kubernetes *KubernetesStatus `json:"kubernetes,omitempty"`

	// rehearsal is the minor step the condition Rehearsed is about.
	// +optional
	Rehearsal RehearsalStatus `json:"rehearsal,omitzero"`

	// components are the rollouts of the API server, the controller manager
	// and the scheduler, and the endpoint the API server is rendered for.
	// +optional
	Components *ComponentsStatus `json:"components,omitempty"`

	// serviceAccount is the ServiceAccount issuers the API server accepts.
	// +optional
	ServiceAccount ServiceAccountStatus `json:"serviceAccount,omitzero"`

	// addons is what Tenant last applied in full inside the tenant, and the
	// endpoint the tenant is rendered for.
	// +optional
	Addons *AddonsStatus `json:"addons,omitempty"`

	// endpoint is where the control plane is reachable.
	// +optional
	Endpoint EndpointStatus `json:"endpoint,omitzero"`

	// credentials are the Secrets clients need.
	// +optional
	Credentials *CredentialsStatus `json:"credentials,omitempty"`

	// datastore is the store in use.
	// +optional
	Datastore DatastoreStatus `json:"datastore,omitzero"`

	// snapshots is where this ControlPlane's continuous snapshots are. The
	// Datastore controller writes it from the Etcd while one exists, and from
	// the target of a restore's copy before that copy starts, keeps it while
	// no Etcd exists, and removes it during the deletion once the prefix is
	// found empty or kept.
	// +optional
	Snapshots SnapshotLocation `json:"snapshots,omitzero"`

	// restore is the restore this ControlPlane's data came from. The Datastore
	// controller writes it and keeps it for the ControlPlane's life, with or
	// without a store.
	// +optional
	Restore RestoreStatus `json:"restore,omitzero"`

	// memberRestore is the last member of the dedicated etcd that the
	// Datastore controller found restored from the store's snapshots or
	// started empty, a new data life the API server's watch cache does not
	// know: Workloads rolls the API server, then the controller manager and
	// the scheduler, once for each. The next one replaces it, and it is kept
	// for the ControlPlane's life, with or without a store.
	// +optional
	MemberRestore MemberRestoreStatus `json:"memberRestore,omitzero"`

	// nodes summarise the tenant's nodes.
	// +optional
	Nodes NodesStatus `json:"nodes,omitzero"`

	// health is present while Lodia holds the controller manager.
	// +optional
	Health *HealthStatus `json:"health,omitempty"`

	// maintenance is the maintenance Lodia was asked for and did.
	// +optional
	Maintenance *MaintenanceStatus `json:"maintenance,omitempty"`
}

// Target is the state Lifecycle rolls towards now.
type Target struct {
	// version is the Kubernetes version the API server rolls to now: one
	// minor at a time towards spec.version, and with
	// maintenance.autoUpdate.kubernetesVersion the newest patch of that minor,
	// moved in the window.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// operatorRevision is the operator revision this tenant may be rendered
	// with: the operator's build version and a digest of its rendering
	// configuration, compared for equality only.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	OperatorRevision string `json:"operatorRevision,omitempty"`

	// datastoreClass is the UID and generation of the DatastoreClass that
	// status.datastore.classRef names which the Etcd may run: an edit of the
	// class, or a class created again under its name, reaches the Etcd once
	// Lifecycle grants it, in the window.
	// +optional
	DatastoreClass DatastoreClassGeneration `json:"datastoreClass,omitzero"`

	// scheduleTime is when a change Lodia initiates may roll: while it waits
	// for the window, the window's next start; while it waits for a slot of
	// the fleet, when it became eligible, in its window and Ready, which
	// orders the queue.
	// +optional
	ScheduleTime *metav1.Time `json:"scheduleTime,omitempty"`
}

// KubernetesStatus is the running version and the upgrade in progress.
type KubernetesStatus struct {
	// version is the oldest of the versions the components and the addons
	// report, and absent until all of them do.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// upgrade is present from the moment a version change starts, a patch
	// moving the target or a minor step passing its preflight, until every
	// component and the addons run target.version.
	// +optional
	Upgrade UpgradeStatus `json:"upgrade,omitzero"`
}

// RehearsalStatus names the minor step a rehearsal ran for.
type RehearsalStatus struct {
	// version is the Kubernetes version the step goes to.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`
}

// UpgradeStatus is the version change in progress.
type UpgradeStatus struct {
	// step is Rehearsal while a minor step is rehearsed on a copy of the
	// API server, then Backup while its pre-upgrade Backup is taken, both
	// before the target moves, then the first of the others not at the
	// target yet.
	// +required
	Step UpgradeStep `json:"step,omitempty"`

	// startTime is when the version change started.
	// +required
	StartTime metav1.Time `json:"startTime,omitzero"`
}

// UpgradeStep is a step of a version change, in their order: the rehearsal
// and the pre-upgrade Backup of a minor step, then the API server, the
// controller manager and the scheduler, and the objects inside the tenant.
// +kubebuilder:validation:Enum=Rehearsal;Backup;APIServer;ControllerManager;Scheduler;Addons
type UpgradeStep string

const (
	UpgradeStepRehearsal         UpgradeStep = "Rehearsal"
	UpgradeStepBackup            UpgradeStep = "Backup"
	UpgradeStepAPIServer         UpgradeStep = "APIServer"
	UpgradeStepControllerManager UpgradeStep = "ControllerManager"
	UpgradeStepScheduler         UpgradeStep = "Scheduler"
	UpgradeStepAddons            UpgradeStep = "Addons"
)

// ComponentsStatus is the rollout of each control plane component, and the
// endpoint the API server is rendered for.
type ComponentsStatus struct {
	// apiServer is the rollout of the API server and the endpoint the granted
	// operator revision has rendered it for.
	// +optional
	APIServer APIServerStatus `json:"apiServer,omitzero"`
	// controllerManager is the rollout of the controller manager.
	// +optional
	ControllerManager ComponentStatus `json:"controllerManager,omitzero"`
	// scheduler is the rollout of the scheduler.
	// +optional
	Scheduler ComponentStatus `json:"scheduler,omitzero"`
}

// APIServerStatus is the API server's rollout and the endpoint the granted
// operator revision has rendered it for.
type APIServerStatus struct {
	ComponentStatus `json:",inline"`

	// endpoint is the status.endpoint the granted operator revision has
	// rendered the API server for, in nodePort mode alone, where the API
	// server's template follows it. Workloads writes it beside the API
	// server's rollout: on a pass that status.target.operatorRevision does not hold,
	// the status.endpoint the pass publishes in the same status write, once
	// its write of the API server's Deployment for it has gone through, and
	// otherwise the previous one, on a pass that waits for an input, meets a
	// refusal before that write or is held, a Deployment a held pass creates
	// included; an API server whose Deployment is gone before its first roll
	// finished has no report, and so no endpoint. Lifecycle grants the running
	// operator revision at once while it is present and is not
	// status.endpoint, by rule 5 of its grant, but not while Progressing is
	// Unsupported, for that revision or for spec.version, or Failed, a refusal
	// standing, RefusedBeforeHold included, or a change under way stopped, nor
	// while Workloads waits for CertificatesReady or DatastoreReady True at
	// the object's generation or for status.datastore.etcdServers, nor on a
	// paused or deleting ControlPlane.
	// +optional
	Endpoint EndpointStatus `json:"endpoint,omitzero"`

	// clientTrustReductionTime is the value of the annotation
	// lodia.io/client-trust-reduction-time that Workloads rendered for the API
	// server, the latest of the one PKI sets on <cp>-client-ca when a write
	// drops from the bundle a certificate not yet expired or a self-issued
	// one, but a request CA past its day outside the end of a rotation of the
	// request CA, or finds no bundle or one without it, a tenant's first
	// included, this field and the one the stored template carries, once
	// every replica runs a template that carries it, available, and no pod of
	// an older template is left, a terminating one included; the previous
	// value until then.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self >= oldSelf",message="clientTrustReductionTime cannot move back"
	ClientTrustReductionTime *metav1.Time `json:"clientTrustReductionTime,omitempty"`
}

// ServiceAccountStatus is the ServiceAccount issuers the API server accepts.
// +kubebuilder:validation:MinProperties=1
type ServiceAccountStatus struct {
	// issuers are the ServiceAccount issuers the API server accepts, the one
	// it signs with first, written by Workloads. An issuer stays for 8784
	// hours after it stopped signing, longer than the longest token it signs,
	// so that no token it signed is refused while it can be valid, and a
	// change of issuer adds none past 10. A platform registers the tenant's
	// public issuer alone, <discovery.url>/<metadata.uid>, with the clouds
	// that trust the tenant once it is listed, and deletes the registration
	// once it leaves: the default issuer is every kubeadm-family cluster's,
	// and an issuer of serviceAccount.issuer is the platform's own to
	// register.
	// +optional
	// +listType=map
	// +listMapKey=url
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=20
	Issuers []ServiceAccountIssuer `json:"issuers,omitempty"`
}

// ServiceAccountIssuer is a ServiceAccount issuer the API server accepts.
type ServiceAccountIssuer struct {
	// url is the issuer, the iss claim of the tokens it signs.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	URL string `json:"url,omitempty"`

	// stoppedSigningTime is when Workloads found that no replica of the API
	// server signs with url any more; absent on the issuer that signs and on
	// one a change brings in.
	// +optional
	StoppedSigningTime *metav1.Time `json:"stoppedSigningTime,omitempty"`
}

// AddonsStatus is what Tenant last applied in full inside the tenant, and the
// endpoint the granted operator revision has rendered the tenant for.
type AddonsStatus struct {
	Rendered `json:",inline"`

	// endpoint is the status.endpoint the granted operator revision has
	// rendered the tenant for: cluster-info, kubeadm-config, kube-proxy's
	// kubeconfig and DaemonSet, the konnectivity agents, apiserver-proxy and
	// the kubernetes Endpoints and EndpointSlice. Tenant writes it beside
	// version: on a pass that status.target.operatorRevision does not hold,
	// the status.endpoint the pass renders, once its writes of every object
	// that names it have gone through, the kubernetes Endpoints and
	// EndpointSlice, which name inCluster alone, only while inCluster is not
	// the previous one's, and otherwise the previous one, on a pass that
	// waits, meets a refusal or another owner's object among those objects,
	// stops before their writes or is held.
	// Lifecycle grants the running operator revision at once while it is
	// present and is not status.endpoint, by rule 5 of its grant, as for
	// components.apiServer.endpoint, but not while AccessReady is not True at
	// the object's generation, AddonsApplied is WaitingForAccess or
	// DatastoreReady is not True, since Tenant writes through the tenant's API
	// server, which serves only while the etcd has quorum.
	// +optional
	Endpoint EndpointStatus `json:"endpoint,omitzero"`
}

// ComponentStatus counts one component's replicas, those its Deployment asks
// for, and says what all of them run.
type ComponentStatus struct {
	RolloutCount `json:",inline"`

	Rendered `json:",inline"`

	// memberRestoreDetectionTime is the value of the annotation
	// lodia.io/member-restore-detection-time that Workloads rendered for the
	// component, once every replica runs a template that carries it, its new
	// replicas all available, old pods that still terminate aside, and the
	// previous value until then. The API server's template carries
	// memberRestore.detectionTime, and the controller manager's and the
	// scheduler's the API server's memberRestoreDetectionTime.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self >= oldSelf",message="memberRestoreDetectionTime cannot move back"
	MemberRestoreDetectionTime *metav1.Time `json:"memberRestoreDetectionTime,omitempty"`
}

// Rendered is what a renderer rolled out in full: for a component, its
// template once every replica is updated and ready, the previous one until
// then; for the addons, the render last applied whole.
type Rendered struct {
	// version is the Kubernetes version of that render.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// operatorRevision is the operator revision of that render, which the
	// annotation lodia.io/operator-revision on its objects records.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	OperatorRevision string `json:"operatorRevision,omitempty"`
}

// EndpointStatus is where the control plane is reachable from outside the
// management cluster and from the tenant's pods. Workloads writes it whole
// once the API server's and konnectivity's public addresses exist; until then
// it is absent.
type EndpointStatus struct {
	// apiServer is the API server's public endpoint.
	// +required
	APIServer HostPort `json:"apiServer,omitzero"`

	// konnectivity is where konnectivity agents reach the konnectivity
	// server.
	// +required
	Konnectivity HostPort `json:"konnectivity,omitzero"`

	// inCluster is where the tenant's pods reach the API server: the
	// endpoint of its kubernetes Service, which Tenant writes.
	// +required
	// +kubebuilder:validation:XValidation:rule="isIP(self.host)",message="must be an IP address"
	InCluster HostPort `json:"inCluster,omitzero"`

	// tunnel is where apiserver-proxy reaches the API server for the
	// tenant's pods; in gateway mode only.
	// +optional
	Tunnel HostPort `json:"tunnel,omitzero"`
}

// HostPort is a host and a port.
type HostPort struct {
	// host is an IP address, an IPv6 one without brackets, or a lowercase DNS
	// name: labels of at most 63 characters, and not digits and dots alone.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="isIP(self) || self.matches('^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?([.][a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$') && !self.matches('^[0-9.]+$')",message="must be an IP address or a lowercase DNS name"
	Host string `json:"host,omitempty"`

	// port is a TCP port.
	// +required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
}

// CredentialsStatus names the Secrets clients need.
type CredentialsStatus struct {
	// adminKubeconfigSecretRef names the admin kubeconfig Secret.
	// +optional
	AdminKubeconfigSecretRef LocalReference `json:"adminKubeconfigSecretRef,omitzero"`

	// caBundleSecretRef names the CAs a client must trust now.
	// +optional
	CABundleSecretRef LocalReference `json:"caBundleSecretRef,omitzero"`

	// notAfter is the earliest expiry among the certificates PKI's Secrets
	// hold for this ControlPlane, its CAs among them. It counts each Secret's
	// own certificate and the newest complete etcd generation, and leaves out
	// the replaced certificates in the CA bundles, the staged kubelet signer
	// and a previous etcd generation.
	// +optional
	NotAfter *metav1.Time `json:"notAfter,omitempty"`
}

// DatastoreStatus is the store the API server uses. The Datastore
// controller writes it whole once the store exists.
type DatastoreStatus struct {
	// etcdServers are where the API server reaches etcd, its --etcd-servers.
	// +required
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=9
	EtcdServers []HostPort `json:"etcdServers,omitempty"`

	// classRef is the DatastoreClass a dedicated etcd was built from.
	// +optional
	ClassRef DatastoreClassStatus `json:"classRef,omitzero"`

	RolloutCount `json:",inline"`

	// operatorRevision is the operator revision the Etcd was rendered with.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	OperatorRevision string `json:"operatorRevision,omitempty"`
}

// SnapshotLocation is where snapshots are: a store, a bucket in it and a
// prefix in the bucket.
type SnapshotLocation struct {
	// provider is the object store's kind.
	// +required
	Provider StoreProvider `json:"provider,omitempty"`

	// endpoint of an S3-compatible store; absent for the provider's own.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Endpoint string `json:"endpoint,omitempty"`

	// bucket is the bucket in the store.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Bucket string `json:"bucket,omitempty"`

	// prefix is the prefix in the bucket.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Prefix string `json:"prefix,omitempty"`

	// datastoreClassName is the DatastoreClass whose store and credentials
	// the snapshots were written with, as the Etcd records it; absent when the
	// Etcd's record is not one status.datastore.classRef takes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	DatastoreClassName string `json:"datastoreClassName,omitempty"`
}

// RestoreStatus is a completed restore from a Backup: the Datastore
// controller writes it once the restored data is cleaned up and a full
// snapshot of it is in the store.
type RestoreStatus struct {
	// backupRef is the Backup restored.
	// +required
	BackupRef UIDReference `json:"backupRef,omitzero"`

	// sourceRef is the ControlPlane the Backup was taken of, which this one
	// replaces: while one with its UID exists in the namespace, the
	// controller manager does not run.
	// +required
	SourceRef UIDReference `json:"sourceRef,omitzero"`

	// completionTime is when the restored data was cleaned up and snapshotted.
	// +required
	CompletionTime metav1.Time `json:"completionTime,omitzero"`
}

// MemberRestoreStatus is a member of the dedicated etcd that came back with a
// new data life: restored by etcd-backup-restore from the store's snapshots,
// at the revision of the last delta snapshot, or started empty.
type MemberRestoreStatus struct {
	// member is the member's name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Member string `json:"member,omitempty"`

	// detectionTime is when an operator replica found the new data life, up
	// to about two minutes after it began, or one second after the
	// detectionTime of the record it replaced when that is not earlier.
	// +required
	// +kubebuilder:validation:XValidation:rule="self >= oldSelf",message="memberRestore.detectionTime cannot move back"
	DetectionTime metav1.Time `json:"detectionTime,omitzero"`

	// from is Snapshots for a member restored from the store's snapshots, and
	// Empty for one that started empty.
	// +required
	From MemberRestoreFrom `json:"from,omitempty"`

	// reportTime is when DatastoreReady first reported it, as MemberRestored.
	// +optional
	ReportTime *metav1.Time `json:"reportTime,omitempty"`
}

// MemberRestoreFrom is what a member's new data life came from.
// +kubebuilder:validation:Enum=Snapshots;Empty
type MemberRestoreFrom string

const (
	// MemberRestoreFromSnapshots is a member restored from the store's
	// snapshots: the writes etcd acknowledged after the last delta snapshot
	// are lost.
	MemberRestoreFromSnapshots MemberRestoreFrom = "Snapshots"
	// MemberRestoreFromEmpty is a member that started empty: every write is
	// lost.
	MemberRestoreFromEmpty MemberRestoreFrom = "Empty"
)

// RolloutCount counts a component's replicas or an etcd's members: how many
// the spec asks for, how many of them are ready, and how many run the current
// spec.
type RolloutCount struct {
	// desiredReplicas is how many the spec asks for.
	// +required
	// +kubebuilder:validation:Minimum=0
	DesiredReplicas *int32 `json:"desiredReplicas,omitempty"`

	// readyReplicas never exceeds desiredReplicas.
	// +required
	// +kubebuilder:validation:Minimum=0
	ReadyReplicas *int32 `json:"readyReplicas,omitempty"`

	// updatedReplicas run the current spec and are available, where a
	// Deployment's counts every replica of the current spec; absent until the
	// controllers that roll them out have observed that spec.
	// +optional
	// +kubebuilder:validation:Minimum=0
	UpdatedReplicas *int32 `json:"updatedReplicas,omitempty"`
}

// DatastoreClassStatus is a DatastoreClass at the generation an etcd was
// built from.
type DatastoreClassStatus struct {
	// name is the DatastoreClass's name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	DatastoreClassGeneration `json:",inline"`
}

// DatastoreClassGeneration is a generation of one DatastoreClass: a class
// deleted and created again under its name has another UID, and starts again
// at generation 1.
type DatastoreClassGeneration struct {
	// uid of the class.
	// +required
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	UID types.UID `json:"uid,omitempty"`

	// generation is the class's generation.
	// +required
	// +kubebuilder:validation:Minimum=1
	Generation int64 `json:"generation,omitempty"`
}

// Count is how many there are and how many of them are ready.
type Count struct {
	// total is how many there are.
	// +required
	// +kubebuilder:validation:Minimum=0
	Total *int32 `json:"total,omitempty"`

	// ready never exceeds Total.
	// +required
	// +kubebuilder:validation:Minimum=0
	Ready *int32 `json:"ready,omitempty"`
}

// NodesStatus summarises the tenant's nodes.
type NodesStatus struct {
	Count `json:",inline"`

	// outdatedKubelets run an older minor than the control plane.
	// +optional
	OutdatedKubelets *int32 `json:"outdatedKubelets,omitempty"`

	// oldestKubeletVersion is the oldest version a node's kubelet reports.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	OldestKubeletVersion string `json:"oldestKubeletVersion,omitempty"`

	// truncated is true when Health stopped listing the Nodes at a bound: total
	// and ready count what it read, and outdatedKubelets and
	// oldestKubeletVersion are absent.
	// +optional
	Truncated *bool `json:"truncated,omitempty"`
}

// HealthStatus reports the controller manager hold.
type HealthStatus struct {
	// controllerManagerHold is present while the hold lasts.
	// +optional
	ControllerManagerHold *ControllerManagerHold `json:"controllerManagerHold,omitempty"`
}

// MaintenanceStatus is the maintenance Lodia was asked for and did.
type MaintenanceStatus struct {
	// lastHandled is the value of the annotation
	// lodia.io/maintain-requested-at that Lifecycle acted on last; a value
	// longer than this field holds is not handled.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	LastHandled string `json:"lastHandled,omitempty"`

	// settlingStartTime is when Lifecycle first found the change it started in
	// the tenant's slot of the fleet no longer rolling; the slot is kept for a
	// settling time after it.
	// +optional
	SettlingStartTime *metav1.Time `json:"settlingStartTime,omitempty"`

	// slotAcquireTime is when the change Lifecycle started took a slot of the
	// fleet: the tenant holds the slot while this is present, until the change
	// settles or the ControlPlane is deleted.
	// +optional
	SlotAcquireTime *metav1.Time `json:"slotAcquireTime,omitempty"`
}

// ControllerManagerHold is one hold of the controller manager's leader lease.
type ControllerManagerHold struct {
	// acquireTime is the Lease's acquireTime.
	// +optional
	AcquireTime *metav1.Time `json:"acquireTime,omitempty"`
	// silentNodes is how many of the counted nodes are silent.
	// +optional
	SilentNodes *int32 `json:"silentNodes,omitempty"`
	// countedNodes is how many nodes the hold counts.
	// +optional
	CountedNodes *int32 `json:"countedNodes,omitempty"`
}
