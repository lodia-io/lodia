// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ControlPlane is one tenant cluster's control plane: an API server with its konnectivity server, a controller manager, a scheduler and a datastore, running as pods in this namespace.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cp
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 32 && self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="the name must be at most 32 lowercase letters, digits and dashes, begin with a letter and not end in a dash"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.target) || !has(self.status.target.version) || int(self.spec.version.split('.')[1]) >= int(self.status.target.version.split('.')[1])",message="the minor version cannot go below that of status.target.version, which the cluster runs or is being upgraded to",fieldPath=".spec.version"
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

// A gate of the controller manager has to be the same on kube-apiserver, since a feature needs it on both.
// With CoordinatedLeaderElection a component only renews the Lease that kube-apiserver's election gives it
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/client-go/tools/leaderelection/leaderelection.go#L374-L383).
// kube-apiserver is then not ready before its informer of LeaseCandidates, which coordination.k8s.io/v1beta1 serves, has synced
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/apiserver/server.go#L156-L162, https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/config.go#L924-L939).

// CEL adds nothing to an address (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/cel/library/ip.go#L146-L187):
// the tenth of a range is the one among its first sixteen whose last four bits are ten.

// ControlPlaneSpec is what the owner of the cluster wants.
// +kubebuilder:validation:XValidation:rule="!has(self.highAvailability) || !has(self.apiServer) || !has(self.apiServer.replicas) || self.apiServer.replicas >= 2",message="apiServer.replicas must be at least 2 with highAvailability"
// +kubebuilder:validation:XValidation:rule="!has(self.apiServer) || !has(self.apiServer.advertiseAddress) || (has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host)))",message="apiServer.advertiseAddress is set only where apiserver-proxy runs: with endpoint.gateway, or with endpoint.loadBalancer unless its host is an IP address"
// +kubebuilder:validation:XValidation:rule="!has(self.apiServer) || !has(self.apiServer.advertiseAddress) || !isIP(self.apiServer.advertiseAddress) || !isCIDR(self.networking.serviceCIDRs[0]) || ip(self.apiServer.advertiseAddress).family() == cidr(self.networking.serviceCIDRs[0]).ip().family()",message="apiServer.advertiseAddress must be of the family of the first service range"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host))) || has(self.apiServer) && has(self.apiServer.advertiseAddress) || !isCIDR(self.networking.serviceCIDRs[0]) || cidr(self.networking.serviceCIDRs[0]).ip().family() == 4",message="an IPv6 first service range needs apiServer.advertiseAddress, which has no IPv6 default"
// +kubebuilder:validation:XValidation:rule="(has(self.apiServer) && has(self.apiServer.advertiseAddress) ? [self.apiServer.advertiseAddress] : (has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host))) ? ['240.0.0.1'] : []).all(a, !isIP(a) || !(self.networking.serviceCIDRs + self.networking.podCIDRs).exists(c, isCIDR(c) && cidr(c).containsIP(a)))",message="the advertise address (apiServer.advertiseAddress, by default 240.0.0.1) must lie outside the service and pod ranges"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.gateway) || has(self.endpoint.loadBalancer) && (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host))) || (has(self.apiServer) && has(self.apiServer.advertiseAddress) ? has(oldSelf.apiServer) && has(oldSelf.apiServer.advertiseAddress) && oldSelf.apiServer.advertiseAddress == self.apiServer.advertiseAddress : !has(oldSelf.apiServer) || !has(oldSelf.apiServer.advertiseAddress))",message="apiServer.advertiseAddress is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.apiServer) && has(self.apiServer.certSANs) ? has(oldSelf.apiServer) && has(oldSelf.apiServer.certSANs) && oldSelf.apiServer.certSANs == self.apiServer.certSANs : !has(oldSelf.apiServer) || !has(oldSelf.apiServer.certSANs)",message="apiServer.certSANs is immutable in v1alpha1"
// +kubebuilder:validation:XValidation:rule="!has(self.endpoint.loadBalancer) || !has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host) || !isCIDR(self.networking.serviceCIDRs[0]) || ip(self.endpoint.loadBalancer.host).family() == cidr(self.networking.serviceCIDRs[0]).ip().family()",message="endpoint.loadBalancer.host, an IP address, must be of the family of the first service range"
// +kubebuilder:validation:XValidation:rule="!has(self.endpoint.loadBalancer) || !has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host) || !(self.networking.serviceCIDRs + self.networking.podCIDRs).exists(c, isCIDR(c) && cidr(c).containsIP(self.endpoint.loadBalancer.host))",message="endpoint.loadBalancer.host, an IP address, must lie outside the service and pod ranges"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.loadBalancer) && has(self.endpoint.loadBalancer.konnectivity) && has(self.endpoint.loadBalancer.konnectivity.host) && isIP(self.endpoint.loadBalancer.konnectivity.host)) || self.networking.podCIDRs.exists(c, isCIDR(c) && cidr(c).ip().family() == ip(self.endpoint.loadBalancer.konnectivity.host).family())",message="endpoint.loadBalancer.konnectivity.host, an IP address, must be of the family of a pod range, which the agents dial it from"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.loadBalancer) && has(self.endpoint.loadBalancer.konnectivity) && has(self.endpoint.loadBalancer.konnectivity.host) && isIP(self.endpoint.loadBalancer.konnectivity.host)) || !(self.networking.serviceCIDRs + self.networking.podCIDRs).exists(c, isCIDR(c) && cidr(c).containsIP(self.endpoint.loadBalancer.konnectivity.host))",message="endpoint.loadBalancer.konnectivity.host, an IP address, must lie outside the service and pod ranges"
// +kubebuilder:validation:XValidation:rule="!(has(self.endpoint.loadBalancer) && has(self.endpoint.loadBalancer.konnectivity) && has(self.endpoint.loadBalancer.konnectivity.host) && isIP(self.endpoint.loadBalancer.konnectivity.host)) || !(has(self.apiServer) && has(self.apiServer.advertiseAddress) ? self.endpoint.loadBalancer.konnectivity.host == self.apiServer.advertiseAddress : (!has(self.endpoint.loadBalancer.host) || !isIP(self.endpoint.loadBalancer.host)) && self.endpoint.loadBalancer.konnectivity.host == '240.0.0.1')",message="endpoint.loadBalancer.konnectivity.host must differ from the advertise address (apiServer.advertiseAddress, by default 240.0.0.1), which each node answers itself"
// +kubebuilder:validation:XValidation:rule="has(self.restoreFrom) == has(oldSelf.restoreFrom)",message="restoreFrom can be set only when the ControlPlane is created, and never removed"
// +kubebuilder:validation:XValidation:rule="has(self.datastoreClassName) == has(oldSelf.datastoreClassName) && (!has(self.datastoreClassName) || self.datastoreClassName == oldSelf.datastoreClassName)",message="datastoreClassName is immutable in v1alpha1"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') || size(self.networking.podCIDRs) == 1",message="kube-controller-manager refuses node-cidr-mask-size with two pod ranges: use node-cidr-mask-size-ipv4 and node-cidr-mask-size-ipv6"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv4') || size(self.networking.podCIDRs) != 1 || !isCIDR(self.networking.podCIDRs[0]) || cidr(self.networking.podCIDRs[0]).ip().family() == 4",message="kube-controller-manager refuses node-cidr-mask-size-ipv4 with an IPv6 pod range alone"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv6') || size(self.networking.podCIDRs) != 1 || !isCIDR(self.networking.podCIDRs[0]) || cidr(self.networking.podCIDRs[0]).ip().family() == 6",message="kube-controller-manager refuses node-cidr-mask-size-ipv6 with an IPv4 pod range alone"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.extraArgs) || !self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') || !isCIDR(self.networking.podCIDRs[0]) || cidr(self.networking.podCIDRs[0]).ip().family() == 6 || self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] <= 32",message="node-cidr-mask-size must be at most 32 with an IPv4 pod range"
// +kubebuilder:validation:XValidation:rule="self.networking.podCIDRs.all(c, !isCIDR(c) || (cidr(c).ip().family() == 4 ? cidr(c).prefixLength() <= (has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv4') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size-ipv4').map(a, int(a.value))[0] : has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] : 24) : cidr(c).prefixLength() <= (has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv6') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size-ipv6').map(a, int(a.value))[0] : has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] : 64) && (has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size-ipv6') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size-ipv6').map(a, int(a.value))[0] : has(self.controllerManager) && has(self.controllerManager.extraArgs) && self.controllerManager.extraArgs.exists(a, a.name == 'node-cidr-mask-size') ? self.controllerManager.extraArgs.filter(a, a.name == 'node-cidr-mask-size').map(a, int(a.value))[0] : 64) - cidr(c).prefixLength() <= 16))",message="a pod range must be at least as wide as one node's, /24 for IPv4 and /64 for IPv6 unless controllerManager.extraArgs sets another, and an IPv6 one at most 16 bits wider"
// +kubebuilder:validation:XValidation:rule="!has(self.serviceAccount) || !has(self.serviceAccount.issuer) || !has(self.apiServer) || !has(self.apiServer.authentication) || !has(self.apiServer.authentication.jwt) || !self.apiServer.authentication.jwt.exists(a, a.issuer.url == self.serviceAccount.issuer)",message="a JWT issuer.url must differ from serviceAccount.issuer"
// +kubebuilder:validation:XValidation:rule="has(self.serviceAccount) && (has(self.serviceAccount.issuer) || has(self.serviceAccount.discovery)) || !has(self.apiServer) || !has(self.apiServer.authentication) || !has(self.apiServer.authentication.jwt) || !self.apiServer.authentication.jwt.exists(a, a.issuer.url == 'https://kubernetes.default.svc.' + self.networking.clusterDomain)",message="a JWT issuer.url must differ from the ServiceAccount issuer, https://kubernetes.default.svc.<networking.clusterDomain> unless serviceAccount sets another"
// +kubebuilder:validation:XValidation:rule="!has(self.controllerManager) || !has(self.controllerManager.featureGates) || self.controllerManager.featureGates.all(g, has(self.apiServer) && has(self.apiServer.featureGates) && g in self.apiServer.featureGates && self.apiServer.featureGates[g] == self.controllerManager.featureGates[g])",message="controllerManager.featureGates sets a gate that apiServer.featureGates does not set to the same value",messageExpression="'controllerManager.featureGates sets ' + self.controllerManager.featureGates.filter(g, (!has(self.apiServer) || !has(self.apiServer.featureGates) || !(g in self.apiServer.featureGates) || self.apiServer.featureGates[g] != self.controllerManager.featureGates[g]) && !self.controllerManager.featureGates.exists(h, h < g && (!has(self.apiServer) || !has(self.apiServer.featureGates) || !(h in self.apiServer.featureGates) || self.apiServer.featureGates[h] != self.controllerManager.featureGates[h])))[0] + ': set it to the same value in apiServer.featureGates'"
// +kubebuilder:validation:XValidation:rule="!(has(self.scheduler) && has(self.scheduler.featureGates) && 'CoordinatedLeaderElection' in self.scheduler.featureGates && self.scheduler.featureGates['CoordinatedLeaderElection']) || has(self.apiServer) && has(self.apiServer.featureGates) && 'CoordinatedLeaderElection' in self.apiServer.featureGates && self.apiServer.featureGates['CoordinatedLeaderElection']",message="CoordinatedLeaderElection on the scheduler needs it in apiServer.featureGates too, or the scheduler never leads"
// +kubebuilder:validation:XValidation:rule="!(has(self.apiServer) && has(self.apiServer.featureGates) && 'CoordinatedLeaderElection' in self.apiServer.featureGates && self.apiServer.featureGates['CoordinatedLeaderElection']) || has(self.apiServer.extraArgs) && self.apiServer.extraArgs.exists(a, a.name == 'runtime-config' && a.value.matches('(^|,)coordination[.]k8s[.]io/v1beta1=true(,|$)') && !a.value.matches('(^|,)coordination[.]k8s[.]io/v1beta1(/leasecandidates)?=false(,|$)'))",message="CoordinatedLeaderElection on kube-apiserver needs coordination.k8s.io/v1beta1=true in the runtime-config of apiServer.extraArgs, and nothing there that turns it or its leasecandidates off"
// +kubebuilder:validation:XValidation:rule="!has(self.addons) || !has(self.addons.coreDNS) || !has(self.addons.coreDNS.forwardZones) || self.addons.coreDNS.forwardZones.all(z, z.zone != self.networking.clusterDomain && !z.zone.endsWith('.' + self.networking.clusterDomain))",message="a zone in addons.coreDNS.forwardZones must be neither networking.clusterDomain nor a name under it, which the cluster's own DNS answers"
// +kubebuilder:validation:XValidation:rule="!has(self.addons) || !has(self.addons.coreDNS) || !has(self.addons.coreDNS.forwardZones) || !isCIDR(self.networking.serviceCIDRs[0]) || self.addons.coreDNS.forwardZones.all(z, z.upstreams.all(u, [u.find('[0-9]+[.][0-9.]+|[0-9a-f:]+')].all(a, !isIP(a) || !(ip(a).family() == 4 ? cidr(a + '/28').masked().ip() == cidr(self.networking.serviceCIDRs[0]).ip() && int(a.substring(a.lastIndexOf('.') + 1)) % 16 == 10 : cidr(a + '/124').masked().ip() == cidr(self.networking.serviceCIDRs[0]).ip() && a.endsWith('a')))))",message="an upstream in addons.coreDNS.forwardZones must not be the tenth address of the first service range, which is the cluster's own DNS: name the DNS server that knows the zone"
type ControlPlaneSpec struct {
	// version is the Kubernetes version, vMAJOR.MINOR.PATCH, any patch of a minor Lodia runs.
	// Lodia upgrades one minor at a time towards it.
	// The minor may go back to that of status.target.version, which gives up a step that has not moved the target yet, and never below it.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:Pattern=`^v1\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`
	Version string `json:"version,omitempty"`

	// highAvailability runs every component with more than one replica, spread by FailureTolerance, and etcd with three members.
	// +optional
	HighAvailability HighAvailability `json:"highAvailability,omitzero"`

	// datastoreClassName names the DatastoreClass the tenant's own etcd is built from; absent, the default class.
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

	// placement says where this control plane's pods run, but for etcd's, which follow the DatastoreClass's placement.
	// They leave a lost node 10 seconds after Kubernetes has tainted it, unless a toleration here tolerates that taint, node.kubernetes.io/not-ready or node.kubernetes.io/unreachable.
	// +optional
	Placement *Placement `json:"placement,omitempty"`

	// maintenance is when Lodia may roll what it starts itself: a release of its own, a patch update or an edit of the DatastoreClass.
	// An edit of spec rolls at once, and a waiting release with it.
	// +optional
	Maintenance *Maintenance `json:"maintenance,omitempty"`

	// health configures how Lodia protects the tenant's workloads.
	// +optional
	Health *Health `json:"health,omitempty"`

	// serviceAccount configures the tokens the API server issues.
	// +optional
	ServiceAccount *ServiceAccount `json:"serviceAccount,omitempty"`

	// restoreFrom starts the datastore from a Backup, whose source this ControlPlane replaces; set only at creation.
	// The restored cluster has new CAs, so its nodes join again and old kubeconfigs stop working.
	// +optional
	RestoreFrom RestoreFrom `json:"restoreFrom,omitzero"`

	// paused stops Lodia's work here, a deletion included; everything keeps running, and KubeconfigRequests and ComponentCredentials are still served.
	// Nothing renews certificates or holds the controller manager meanwhile: in gateway mode every pod of the tenant loses its API 30 days after the renewal time of the tunnel's client certificate.
	// +optional
	Paused *bool `json:"paused,omitempty"`
}

// HighAvailability is the failure a control plane survives.
type HighAvailability struct {
	// failureTolerance is Node, replicas spread over nodes, or Zone, over zones by topology.kubernetes.io/zone too.
	// etcd needs three nodes, or three zones, and a replica without a place stays Pending.
	// It cannot change once set; highAvailability can be removed.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="failureTolerance is immutable once set"
	FailureTolerance FailureTolerance `json:"failureTolerance,omitempty"`
}

// FailureTolerance is the failure domain replicas are spread across.
// +kubebuilder:validation:Enum=Node;Zone
type FailureTolerance string

// Endpoint is exactly one of Gateway, LoadBalancer and NodePort.
// It cannot change but for the load balancer's annotations, source ranges and traffic policy and konnectivity's annotations.
// +kubebuilder:validation:MinProperties=1
// +kubebuilder:validation:XValidation:rule="[has(self.gateway), has(self.loadBalancer), has(self.nodePort)].filter(x, x).size() == 1",message="set exactly one of gateway, loadBalancer and nodePort"
// +kubebuilder:validation:XValidation:rule="[has(self.gateway), has(self.loadBalancer), has(self.nodePort)] == [has(oldSelf.gateway), has(oldSelf.loadBalancer), has(oldSelf.nodePort)] && (!has(self.gateway) || self.gateway == oldSelf.gateway) && (!has(self.loadBalancer) || [has(self.loadBalancer.host), has(self.loadBalancer.loadBalancerClass), has(self.loadBalancer.konnectivity) && has(self.loadBalancer.konnectivity.host)] == [has(oldSelf.loadBalancer.host), has(oldSelf.loadBalancer.loadBalancerClass), has(oldSelf.loadBalancer.konnectivity) && has(oldSelf.loadBalancer.konnectivity.host)] && (!has(self.loadBalancer.host) || self.loadBalancer.host == oldSelf.loadBalancer.host) && (!has(self.loadBalancer.loadBalancerClass) || self.loadBalancer.loadBalancerClass == oldSelf.loadBalancer.loadBalancerClass) && (!has(self.loadBalancer.konnectivity) || !has(self.loadBalancer.konnectivity.host) || self.loadBalancer.konnectivity.host == oldSelf.loadBalancer.konnectivity.host))",message="endpoint is immutable in v1alpha1 but for loadBalancer.annotations, loadBalancer.loadBalancerSourceRanges, loadBalancer.externalTrafficPolicy and loadBalancer.konnectivity.annotations"
type Endpoint struct {
	// gateway attaches routes to a shared Gateway that routes by SNI.
	// +optional
	Gateway GatewayEndpoint `json:"gateway,omitzero"`

	// A server-side apply that empties an object leaves null there, which the schema refuses, unless the object is atomic
	// (https://github.com/kubernetes-sigs/structured-merge-diff/issues/305).

	// loadBalancer creates two Services of type LoadBalancer for this control plane, the API server's on 443 and konnectivity's on 8132.
	// +optional
	// +structType=atomic
	LoadBalancer *LoadBalancerEndpoint `json:"loadBalancer,omitempty"`

	// nodePort creates two Services of type NodePort, reached at the address of one node of the management cluster; for development, since the joined nodes are cut off once that node is gone.
	// +optional
	NodePort *NodePortEndpoint `json:"nodePort,omitempty"`
}

// GatewayEndpoint is a shared Gateway and the hostnames this control plane takes on it.
type GatewayEndpoint struct {
	// parentRef is the Gateway with a TLS passthrough listener.
	// +required
	ParentRef ParentReference `json:"parentRef,omitzero"`

	// hostnames are the names routed to this control plane; the platform's DNS points each of them at the Gateway.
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

	// sectionName is the listener's name, required since a route without it lands on every listener its hostname fits.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	SectionName string `json:"sectionName,omitempty"`
}

// GatewayHostnames are the SNI names of one control plane.
// +kubebuilder:validation:XValidation:rule="self.apiServer != self.konnectivity && self.apiServer != self.tunnel && self.konnectivity != self.tunnel",message="apiServer, konnectivity and tunnel must be three different hostnames"
type GatewayHostnames struct {
	// apiServer is the public API hostname.
	// +required
	APIServer Hostname `json:"apiServer,omitempty"`

	// konnectivity is where konnectivity agents connect.
	// +required
	Konnectivity Hostname `json:"konnectivity,omitempty"`

	// tunnel is the hostname apiserver-proxy on every node dials, inside TLS, for the tenant's pods to reach their API server.
	// +required
	Tunnel Hostname `json:"tunnel,omitempty"`
}

// LoadBalancerEndpoint configures the control plane's two LoadBalancer Services, the API server's and konnectivity's.
type LoadBalancerEndpoint struct {
	// host is the address this tenant is reached at, which the platform owns and points at its load balancer: an IP address the load balancer itself reports, or a DNS name.
	// Absent, it is the load balancer's own, and one made again with another address cuts off every joined node.
	// +optional
	Host EndpointHost `json:"host,omitempty"`

	// loadBalancerClass is the loadBalancerClass of both Services.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="!format.qualifiedName().validate(self).hasValue()",message="must be a qualified name, as the loadBalancerClass of a Service is"
	LoadBalancerClass string `json:"loadBalancerClass,omitempty"`

	// loadBalancerSourceRanges limit who may connect to either load balancer.
	// They must hold the nodes, and the management cluster, whose probes decide Reachable.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	LoadBalancerSourceRanges []CIDR `json:"loadBalancerSourceRanges,omitempty"`

	// externalTrafficPolicy is that of the API server's Service alone, Cluster by default.
	// Local keeps the caller's address, which the audit log then names, where the load balancer passes it on.
	// Under it only nodes with an API server take connections, so set highAvailability, and a load balancer that checks the nodes.
	// +optional
	// +kubebuilder:validation:Enum=Cluster;Local
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicy `json:"externalTrafficPolicy,omitempty"`

	// annotations are added to the API server's Service alone; what konnectivity's load balancer needs too, such as an internal scheme, goes into konnectivity.annotations.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, !format.qualifiedName().validate(k.lowerAscii()).hasValue())",message="a key must be a qualified name in any case, as the key of an annotation is"
	Annotations map[string]string `json:"annotations,omitempty"`

	// konnectivity configures the load balancer of konnectivity's own Service, <ControlPlane>-konnectivity, which the agents dial; its loadBalancerClass and loadBalancerSourceRanges are the ones above.
	// +optional
	Konnectivity *KonnectivityLoadBalancer `json:"konnectivity,omitempty"`
}

// KonnectivityLoadBalancer configures konnectivity's load balancer.
type KonnectivityLoadBalancer struct {
	// host is the address the agents dial, which the platform owns and points at konnectivity's load balancer, host above where both share an address; absent, the load balancer's own, and the endpoint waits for it.
	// +optional
	Host EndpointHost `json:"host,omitempty"`

	// annotations are added to konnectivity's Service.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, !format.qualifiedName().validate(k.lowerAscii()).hasValue())",message="a key must be a qualified name in any case, as the key of an annotation is"
	Annotations map[string]string `json:"annotations,omitempty"`
}

// EndpointHost is an IP address, unicast, neither loopback nor link-local, in canonical form, or a lowercase DNS name.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=253
// +kubebuilder:validation:XValidation:rule="isIP(self) && ip.isCanonical(self) && ip(self).isGlobalUnicast() || self.matches('^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?([.][a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$') && !self.matches('^[0-9.]+$')",message="must be a unicast IP address in canonical form, neither loopback nor link-local, or a lowercase DNS name"
type EndpointHost string

// NodePortEndpoint has no settings yet.
type NodePortEndpoint struct{}

// Networking holds the tenant cluster's address ranges.
// The service and pod ranges must not overlap.
// +kubebuilder:validation:XValidation:rule="self.serviceCIDRs.all(s, !isCIDR(s) || self.podCIDRs.all(p, !isCIDR(p) || !cidr(s).containsCIDR(p) && !cidr(p).containsCIDR(s)))",message="the service and pod ranges must not overlap"
type Networking struct {
	// serviceCIDRs are the ranges Services get addresses from: one, or one of each IP family.
	// The first address of the first range is the kubernetes Service, the tenth CoreDNS.
	// +required
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:XValidation:rule="!isCIDR(self[0]) || cidr(self[0]).prefixLength() <= (cidr(self[0]).ip().family() == 4 ? 28 : 124)",message="the first service range needs at least 16 addresses: its tenth is CoreDNS's"
	// +kubebuilder:validation:XValidation:rule="self.all(c, !isCIDR(c) || cidr(c).ip().family() == 4 || cidr(c).prefixLength() >= 64)",message="an IPv6 service range must be a /64 or smaller: the API server gives no Service an address of a larger one"
	// +kubebuilder:validation:XValidation:rule="size(self) < 2 || !self.all(c, isCIDR(c)) || cidr(self[0]).ip().family() != cidr(self[1]).ip().family()",message="two ranges must be of two IP families"
	ServiceCIDRs []CIDR `json:"serviceCIDRs,omitempty"`

	// podCIDRs are the ranges node CIDRs are allocated from: one, or one of each IP family.
	// A node gets a /24 of IPv4 or a /64 of IPv6, unless controllerManager.extraArgs sets another mask, so a /16 ends at 256 nodes.
	// +required
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:XValidation:rule="size(self) < 2 || !self.all(c, isCIDR(c)) || cidr(self[0]).ip().family() != cidr(self[1]).ip().family()",message="two ranges must be of two IP families"
	PodCIDRs []CIDR `json:"podCIDRs,omitempty"`

	// clusterDomain is the cluster's DNS domain.
	// +optional
	// +kubebuilder:default=cluster.local
	ClusterDomain Hostname `json:"clusterDomain,omitempty"`
}

// APIServer configures kube-apiserver.
// +kubebuilder:validation:XValidation:rule="!has(self.extraArgs) || !has(self.admission) || !has(self.admission.eventRateLimit) || self.extraArgs.all(a, a.name != 'disable-admission-plugins' || !a.value.matches('(^|,)EventRateLimit(,|$)'))",message="disable-admission-plugins cannot name EventRateLimit while admission.eventRateLimit is set"
// +kubebuilder:validation:XValidation:rule="!has(self.extraArgs) || !has(self.admission) || !has(self.admission.podSecurity) || self.extraArgs.all(a, a.name != 'disable-admission-plugins' || !a.value.matches('(^|,)PodSecurity(,|$)'))",message="disable-admission-plugins cannot name PodSecurity while admission.podSecurity is set"
// +kubebuilder:validation:XValidation:rule="!has(self.extraArgs) || has(self.admission) && has(self.admission.eventRateLimit) || self.extraArgs.all(a, a.name != 'enable-admission-plugins' || !a.value.matches('(^|,)EventRateLimit(,|$)'))",message="EventRateLimit does not start without limits: set admission.eventRateLimit, which enables it, instead of naming it in enable-admission-plugins"
type APIServer struct {
	// replicas of the API server; 1 by default, 2 with high availability.
	// Only with it does each need a node of its own; without it several may share one.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=5
	Replicas int32 `json:"replicas,omitempty"`

	// certSANs are extra names on the API server's serving certificate.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=16
	CertSANs []Hostname `json:"certSANs,omitempty"`

	// advertiseAddress is the address apiserver-proxy owns on every node, which it does in gateway mode and in loadBalancer mode unless endpoint.loadBalancer.host is an IP address, and is set nowhere else: 240.0.0.1 by default when the first service range is IPv4, and required when it is IPv6.
	// It cannot change.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=45
	// +kubebuilder:validation:XValidation:rule="isIP(self) && ip.isCanonical(self) && ip(self).isGlobalUnicast()",message="must be a unicast IP address in canonical form, neither loopback nor link-local"
	AdvertiseAddress string `json:"advertiseAddress,omitempty"`

	// authentication configures structured authentication; the anonymous section is Lodia's.
	// +optional
	Authentication *Authentication `json:"authentication,omitempty"`

	// audit records the API server's requests by its policy to the log of the container audit of each of its pods; absent, nothing is recorded.
	// +optional
	Audit Audit `json:"audit,omitzero"`

	// admission configures the admission plugins EventRateLimit and PodSecurity; absent, kube-apiserver runs with their defaults, the first off.
	// +optional
	Admission Admission `json:"admission,omitzero"`

	// encryption configures the encryption of Secrets at rest, and an absent one counts as secretbox.
	// Where its provider changes, the new one writes after 25 hours, or at once after a change back whose key your copies have already, and every Secret is written again with it.
	// A CredentialRotation of EncryptionKey with a gracePeriodSeconds of 0 beside the change has it write sooner.
	// +optional
	Encryption *Encryption `json:"encryption,omitempty"`

	// kube-apiserver reads a list as CSV, and in runtime-config it trims blanks and takes 1 and t for true
	// (https://github.com/spf13/pflag/blob/v1.0.10/string_slice.go#L22-L29, https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/component-base/cli/flag/configuration_map.go#L36-L48,
	// https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/resourceconfig/helpers.go#L207-L220).
	// The rules that look for a name there would miss one written so.
	// @todo: lower the floor of event-ttl with todo.md's item on etcd-backup-restore#1045: until then an Event's lease that expires while a restore replays deltas drops a write or aborts it.

	// extraArgs are flags passed to kube-apiserver as written.
	// The schema refuses those Lodia sets or relies on and those that name a file; one kube-apiserver refuses makes its new pods exit, which APIServerReady names.
	// enable-admission-plugins and api-audiences add to Lodia's own values. featureGates sets feature-gates.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name.matches('^[a-z0-9]+(-[a-z0-9]+)*$'))",message="a name must be a flag's name in lower case, its words joined by single dashes and none in front, such as logging-format"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['advertise-address', 'allow-privileged', 'authentication-config', 'authorization-mode', 'client-ca-file', 'egress-selector-config-file', 'enable-bootstrap-token-auth', 'encryption-provider-config', 'encryption-provider-config-automatic-reload', 'endpoint-reconciler-type', 'etcd-cafile', 'etcd-certfile', 'etcd-healthcheck-timeout', 'etcd-keyfile', 'etcd-servers', 'feature-gates', 'goaway-chance', 'kubelet-client-certificate', 'kubelet-client-key', 'kubelet-preferred-address-types', 'profiling', 'proxy-client-cert-file', 'proxy-client-key-file', 'requestheader-allowed-names', 'requestheader-client-ca-file', 'requestheader-extra-headers-prefix', 'requestheader-group-headers', 'requestheader-username-headers', 'secure-port', 'service-account-issuer', 'service-account-jwks-uri', 'service-account-signing-endpoint', 'service-cluster-ip-range', 'shutdown-delay-duration', 'shutdown-watch-termination-grace-period', 'tls-cert-file', 'tls-private-key-file'])",messageExpression="'Lodia sets --' + self.name + ' itself'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['bind-address', 'emulated-version', 'emulation-forward-compatible', 'enable-logs-handler', 'etcd-prefix', 'etcd-servers-overrides', 'min-compatibility-version', 'request-timeout', 'runtime-config-emulation-forward-compatible', 'shutdown-send-retry-after'])",messageExpression="'Lodia relies on the default of --' + self.name"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['admission-control', 'anonymous-auth', 'apiserver-count', 'authorization-config', 'authorization-policy-file', 'authorization-webhook-cache-authorized-ttl', 'authorization-webhook-cache-unauthorized-ttl', 'authorization-webhook-config-file', 'authorization-webhook-version', 'cert-dir', 'contention-profiling', 'service-account-key-file', 'service-account-signing-key-file'] || self.name.startsWith('oidc-'))",messageExpression="self.name.startsWith('oidc-') ? 'set spec.apiServer.authentication instead of --' + self.name : '--' + self.name + ' conflicts with a flag that Lodia sets'"
	// +kubebuilder:validation:items:XValidation:rule="self.name != 'debug-socket-path'",messageExpression="'--' + self.name + ' writes to the filesystem of its container, which is read-only'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['allow-metric-labels-manifest', 'kubelet-certificate-authority', 'storage-compression-config', 'tls-sni-cert-key', 'token-auth-file', 'tracing-config-file'] || self.name.startsWith('authentication-token-webhook-'))",messageExpression="'--' + self.name + ' needs a file, and the pod holds none of yours'"
	// +kubebuilder:validation:items:XValidation:rule="self.name != 'admission-control-config-file'",message="set spec.apiServer.admission instead of --admission-control-config-file"
	// +kubebuilder:validation:items:XValidation:rule="!self.name.startsWith('audit-')",messageExpression="'set spec.apiServer.audit instead of --' + self.name + ': Lodia takes no audit flag'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['peer-advertise-ip', 'peer-advertise-port', 'peer-ca-file'])",messageExpression="'--' + self.name + ' is for the mixed-version proxy, which Lodia turns off: the replicas share one address'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['help', 'version'])",messageExpression="'--' + self.name + ' makes the component exit, or report another version than the one it runs'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['disable-admission-plugins', 'enable-admission-plugins']) || self.value.matches('^[A-Za-z0-9]+(,[A-Za-z0-9]+)*$')",messageExpression="self.name + ' must be plugin names joined by commas, without spaces'"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'disable-admission-plugins' || !a.value.matches('(^|,)NodeRestriction(,|$)'))",message="disable-admission-plugins cannot name NodeRestriction, which Lodia enables"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'api-audiences' || a.value.matches(r'^[^,\\x22\\s]+(,[^,\\x22\\s]+)*$'))",message="api-audiences must be audiences joined by commas, without spaces, quotes or an empty one"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'service-account-max-token-expiration' || size(a.value) > 0 && a.value.matches('^([1-9][0-9]*h)?([1-9]m|[1-5][0-9]m)?([1-9]s|[1-5][0-9]s)?$'))",message="service-account-max-token-expiration must be written as 720h or 1h30m: hours, then minutes and seconds below 60, without a part that is zero"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'service-account-max-token-expiration' || duration(a.value) >= duration('1h') && duration(a.value) <= duration('8760h'))",message="service-account-max-token-expiration must be from 1h to 8760h; without the flag it is 8760h"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'event-ttl' || a.value.matches('^[-+]?(0|(([0-9]+([.][0-9]*)?|[.][0-9]+)(ns|us|µs|μs|ms|s|m|h))+)$'))",message="event-ttl must be a duration such as 2h or 90m"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'event-ttl' || duration(a.value) >= duration('1h'))",message="event-ttl must be at least 1h: Events that expire sooner can break a restore, and with 0 they never expire and fill etcd"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'runtime-config' || a.value.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?(/[a-z0-9]([-a-z0-9.]*[a-z0-9])?){0,2}=(true|false)(,[a-z0-9]([-a-z0-9.]*[a-z0-9])?(/[a-z0-9]([-a-z0-9.]*[a-z0-9])?){0,2}=(true|false))*$'))",message="runtime-config must be pairs of an API and true or false, joined by commas without spaces, such as coordination.k8s.io/v1beta1=true,api/alpha=false"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'runtime-config' || !a.value.matches('(^|,)(api/(all|ga)|((api/)?v1|(apps|rbac[.]authorization[.]k8s[.]io|discovery[.]k8s[.]io|coordination[.]k8s[.]io|certificates[.]k8s[.]io|authentication[.]k8s[.]io|authorization[.]k8s[.]io|apiregistration[.]k8s[.]io)/v1)(/[^,=]+)?)=false(,|$)'))",message="runtime-config cannot turn off api/all, api/ga, or a group version Lodia's controllers use or a resource of one: v1, apps/v1, rbac.authorization.k8s.io/v1, discovery.k8s.io/v1, coordination.k8s.io/v1, certificates.k8s.io/v1, authentication.k8s.io/v1, authorization.k8s.io/v1 and apiregistration.k8s.io/v1"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'runtime-config' || !a.value.matches('(^|,)(admissionregistration[.]k8s[.]io|apiextensions[.]k8s[.]io|networking[.]k8s[.]io|node[.]k8s[.]io|resource[.]k8s[.]io|scheduling[.]k8s[.]io|storage[.]k8s[.]io)/v1(/[^,=]+)?=false(,|$)'))",message="runtime-config cannot turn off a group version kube-apiserver needs to become ready, or a resource of one: admissionregistration.k8s.io/v1, apiextensions.k8s.io/v1, networking.k8s.io/v1, node.k8s.io/v1, resource.k8s.io/v1, scheduling.k8s.io/v1 and storage.k8s.io/v1"
	ExtraArgs []Arg `json:"extraArgs,omitempty"`

	// A component takes kube:<gate>, and a name between blanks, for that gate, which the rules that name a gate would miss
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/component-base/compatibility/registry.go#L402-L408, https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/component-base/featuregate/feature_gate.go#L376-L381).

	// featureGates are passed to kube-apiserver, each under its gate's bare name.
	// A gate that needs an alpha or beta API needs that API in extraArgs' runtime-config too, or kube-apiserver may never become ready.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="!('ExternalServiceAccountTokenSigner' in self) || self['ExternalServiceAccountTokenSigner']",message="ExternalServiceAccountTokenSigner must stay on: Lodia's service-account-signing-endpoint needs it"
	// +kubebuilder:validation:XValidation:rule="!('StructuredAuthenticationConfigurationEgressSelector' in self) || self['StructuredAuthenticationConfigurationEgressSelector']",message="StructuredAuthenticationConfigurationEgressSelector must stay on: the egressSelectorType that Lodia sets needs it"
	// +kubebuilder:validation:XValidation:rule="!('UnknownVersionInteroperabilityProxy' in self) || !self['UnknownVersionInteroperabilityProxy']",message="UnknownVersionInteroperabilityProxy must stay off: it reaches no other replica here, and its etcd lease can break a restore"
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Z][A-Za-z0-9]*$'))",message="a key must be a gate's bare name, such as CoordinatedLeaderElection, without spaces or a prefix such as kube:"
	// +kubebuilder:validation:XValidation:rule="!('AllAlpha' in self) && !('AllBeta' in self)",message="AllAlpha and AllBeta are refused, since the gates they set change with each minor version: name each gate instead"
	FeatureGates map[string]bool `json:"featureGates,omitempty"`

	// resources merge by name over the operator's defaults.resources for the component's container.
	// +optional
	Resources *Resources `json:"resources,omitempty"`
}

// Encryption is how Secrets are encrypted in the datastore.
type Encryption struct {
	// provider is secretbox or aescbc, which encrypt Secrets with a key Lodia makes, or identity, which stores them unencrypted.
	// +optional
	// +kubebuilder:default=secretbox
	Provider EncryptionProvider `json:"provider,omitempty"`
}

// EncryptionProvider is an encryption at rest provider.
// +kubebuilder:validation:Enum=identity;secretbox;aescbc
type EncryptionProvider string

// Arg is a flag of a component and its value.
type Arg struct {
	// name is the flag's name as the component spells it, without the dashes in front.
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
	// kube-controller-manager reads a mask of 024 as octal and one of 0 as unset
	// (https://github.com/spf13/pflag/blob/v1.0.10/int32.go#L13-L17, https://github.com/kubernetes/kubernetes/blob/v1.37.4/cmd/kube-controller-manager/app/core.go#L943-L945).
	// From a mask longer than an address it gives no node a range, and says nothing
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controller/nodeipam/ipam/cidrset/cidr_set.go#L86-L104).

	// extraArgs are flags passed to the component as written.
	// The schema refuses those Lodia sets or relies on and those that name a file.
	// controllers adds to Lodia's list: with -csrapproving a platform approves the kubelets' certificates itself.
	// cluster-signing-duration, 720h by default, can only shorten their life. featureGates sets feature-gates.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name.matches('^[a-z0-9]+(-[a-z0-9]+)*$'))",message="a name must be a flag's name in lower case, its words joined by single dashes and none in front, such as logging-format"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['allocate-node-cidrs', 'authentication-kubeconfig', 'authorization-kubeconfig', 'bind-address', 'client-ca-file', 'cluster-cidr', 'cluster-name', 'cluster-signing-kubelet-client-cert-file', 'cluster-signing-kubelet-client-key-file', 'feature-gates', 'kubeconfig', 'leader-elect', 'leader-elect-lease-duration', 'leader-elect-renew-deadline', 'leader-elect-resource-lock', 'leader-elect-resource-name', 'leader-elect-resource-namespace', 'leader-elect-retry-period', 'node-monitor-grace-period', 'node-monitor-period', 'requestheader-client-ca-file', 'root-ca-file', 'service-cluster-ip-range', 'use-service-account-credentials'])",messageExpression="'Lodia sets --' + self.name + ' itself'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['authorization-always-allow-paths', 'cidr-allocator-type', 'emulated-version', 'min-compatibility-version', 'secure-port'])",messageExpression="'Lodia relies on the default of --' + self.name"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['cluster-signing-cert-file', 'cluster-signing-key-file', 'master', 'service-account-private-key-file'])",messageExpression="'--' + self.name + ' conflicts with a flag that Lodia sets'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['allow-metric-labels-manifest', 'cloud-config', 'cluster-signing-kube-apiserver-client-cert-file', 'cluster-signing-kube-apiserver-client-key-file', 'cluster-signing-kubelet-serving-cert-file', 'cluster-signing-kubelet-serving-key-file', 'cluster-signing-legacy-unknown-cert-file', 'cluster-signing-legacy-unknown-key-file', 'leader-migration-config', 'pv-recycler-pod-template-filepath-hostpath', 'pv-recycler-pod-template-filepath-nfs', 'service-serving-signer-cert', 'service-serving-signer-key', 'service-serving-trust-bundle', 'tls-cert-file', 'tls-private-key-file', 'tls-sni-cert-key'])",messageExpression="'--' + self.name + ' needs a file, and the pod holds none of yours'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['cert-dir', 'enable-hostpath-provisioner'])",messageExpression="'--' + self.name + ' writes to the filesystem of its container, which is read-only'"
	// +kubebuilder:validation:XValidation:rule="self.all(a, !(a.name in ['node-cidr-mask-size', 'node-cidr-mask-size-ipv4', 'node-cidr-mask-size-ipv6']) || a.value.matches('^[1-9][0-9]*$'))",message="a node mask size must be a number such as 24, without a sign or a leading zero"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'node-cidr-mask-size-ipv4' || int(a.value) <= 32)",message="node-cidr-mask-size-ipv4 must be at most 32"
	// +kubebuilder:validation:XValidation:rule="self.all(a, !(a.name in ['node-cidr-mask-size', 'node-cidr-mask-size-ipv6']) || int(a.value) <= 128)",message="a node mask size must be at most 128"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['help', 'version'])",messageExpression="'--' + self.name + ' makes the component exit, or report another version than the one it runs'"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'controllers' || a.value.matches('^([*]|-?[a-z0-9]+(-[a-z0-9]+)*)(,([*]|-?[a-z0-9]+(-[a-z0-9]+)*))*$'))",message="controllers must be names joined by commas without spaces, each with or without a leading dash, such as *,-ttl-controller"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'controllers' || !a.value.matches('(^|,)-(certificatesigningrequest-signing-controller|csrsigning|bootstrap-signer-controller|bootstrapsigner|token-cleaner-controller|tokencleaner|root-ca-certificate-publisher-controller|root-ca-cert-publisher)(,|$)'))",message="controllers cannot turn off a controller nodes join by: the CSR signer, the bootstrap signer, the token cleaner and the root CA publisher"
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name != 'cluster-signing-duration' || a.value.matches('^[-+]?(0|(([0-9]+([.][0-9]*)?|[.][0-9]+)(ns|us|µs|μs|ms|s|m|h))+)$') && duration(a.value) >= duration('10m') && duration(a.value) <= duration('720h'))",message="cluster-signing-duration must be from 10m to 720h, such as 168h"
	ExtraArgs []Arg `json:"extraArgs,omitempty"`

	// featureGates are passed to the component, each under its gate's bare name and set to the same value in apiServer.featureGates.
	// If runtime-config there does not turn on the API a gate needs, its controllers stand still and no condition says so.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Z][A-Za-z0-9]*$'))",message="a key must be a gate's bare name, such as CoordinatedLeaderElection, without spaces or a prefix such as kube:"
	// +kubebuilder:validation:XValidation:rule="!('AllAlpha' in self) && !('AllBeta' in self)",message="AllAlpha and AllBeta are refused, since the gates they set change with each minor version: name each gate instead"
	FeatureGates map[string]bool `json:"featureGates,omitempty"`

	// resources merge by name over the operator's defaults.resources for the component's container.
	// +optional
	Resources *Resources `json:"resources,omitempty"`
}

// Scheduler configures kube-scheduler.
type Scheduler struct {
	// extraArgs are flags passed to kube-scheduler as written.
	// The schema refuses those Lodia sets or relies on, those that name a file, and those kube-scheduler ignores beside the configuration file Lodia passes.
	// featureGates sets feature-gates.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="self.all(a, a.name.matches('^[a-z0-9]+(-[a-z0-9]+)*$'))",message="a name must be a flag's name in lower case, its words joined by single dashes and none in front, such as logging-format"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['authentication-kubeconfig', 'authorization-kubeconfig', 'bind-address', 'config', 'feature-gates', 'leader-elect', 'leader-elect-resource-lock', 'leader-elect-resource-name', 'leader-elect-resource-namespace'])",messageExpression="'Lodia sets --' + self.name + ' itself'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['authorization-always-allow-paths', 'emulated-version', 'min-compatibility-version', 'secure-port'])",messageExpression="'Lodia relies on the default of --' + self.name"
	// +kubebuilder:validation:items:XValidation:rule="self.name != 'master'",messageExpression="'--' + self.name + ' conflicts with a flag that Lodia sets'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['contention-profiling', 'kube-api-burst', 'kube-api-content-type', 'kube-api-qps', 'kubeconfig', 'profiling'])",messageExpression="'kube-scheduler ignores --' + self.name + ' beside the configuration file that Lodia passes'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['allow-metric-labels-manifest', 'client-ca-file', 'requestheader-client-ca-file', 'tls-cert-file', 'tls-private-key-file', 'tls-sni-cert-key'])",messageExpression="'--' + self.name + ' needs a file, and the pod holds none of yours'"
	// +kubebuilder:validation:items:XValidation:rule="self.name != 'cert-dir'",messageExpression="'--' + self.name + ' writes to the filesystem of its container, which is read-only'"
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['help', 'version', 'write-config-to'])",messageExpression="'--' + self.name + ' makes the component exit, or report another version than the one it runs'"
	ExtraArgs []Arg `json:"extraArgs,omitempty"`

	// featureGates are passed to kube-scheduler, each under its gate's bare name.
	// A gate that needs an alpha or beta API needs that API in apiServer.extraArgs' runtime-config too, or kube-scheduler never becomes ready.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Z][A-Za-z0-9]*$'))",message="a key must be a gate's bare name, such as CoordinatedLeaderElection, without spaces or a prefix such as kube:"
	// +kubebuilder:validation:XValidation:rule="!('AllAlpha' in self) && !('AllBeta' in self)",message="AllAlpha and AllBeta are refused, since the gates they set change with each minor version: name each gate instead"
	FeatureGates map[string]bool `json:"featureGates,omitempty"`

	// resources merge by name over the operator's defaults.resources for the component's container.
	// +optional
	Resources *Resources `json:"resources,omitempty"`

	// nodeResourcesFit configures the plugin of that name on the default profile, the one of the pods that name no scheduler.
	// A change rolls the scheduler's pods, and no other component's.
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
	// The gate before kube-apiserver counts the ready agents by a metric that konnectivity-server has from v0.34.0 on
	// (https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.34.0/pkg/server/metrics/metrics.go#L119-L129).

	// version pins the konnectivity version across a Kubernetes upgrade; absent follows the version table.
	// +optional
	// +kubebuilder:validation:Pattern=`^v0\.[0-9]+\.[0-9]+$`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule="!self.matches('^v0[.][0-9]+[.][0-9]+$') || int(self.split('.')[1]) >= 34",message="must be at least v0.34.0: Lodia cannot run an earlier konnectivity-server"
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

	// replicas of the Deployment mode; 1 by default.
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

	// mode is iptables or nftables.
	// +optional
	// +kubebuilder:default=iptables
	Mode ProxyMode `json:"mode,omitempty"`

	// healthzBindAddress is the IP address and the port kube-proxy serves its health check on, as kube-proxy takes them, an IPv6 address in brackets: beyond loopback for cloud load balancers; 127.0.0.1:10256 by default.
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
	// maxPerCore is kube-proxy's conntrack.maxPerCore, the connections tracked per CPU core; 0 leaves the node's nf_conntrack_max as it is.
	// Unset means kube-proxy's default.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxPerCore *int32 `json:"maxPerCore,omitempty"`
}

// ProxyMode is kube-proxy's mode.
// +kubebuilder:validation:Enum=iptables;nftables
type ProxyMode string

// CoreDNS configures cluster DNS.
// +kubebuilder:validation:XValidation:rule="!has(self.forwardZones) || size(self.forwardZones) == 0 || !has(self.enabled) || self.enabled",message="forwardZones must be empty while enabled is false: Lodia then runs no CoreDNS that would forward them"
type CoreDNS struct {
	// enabled is false when the tenant brings its own DNS, which must answer at the tenth address of the first service range, where every kubelet sends its pods.
	// +optional
	// +kubebuilder:default=true
	Enabled *bool `json:"enabled,omitempty"`

	// replicas of CoreDNS.
	// +optional
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	Replicas int32 `json:"replicas,omitempty"`

	// forwardZones are the DNS zones that CoreDNS asks other DNS servers for, such as those of a company's own network.
	// The queries leave from the tenant's nodes, so each server has to be reachable from them.
	// The cluster still answers for its own names and for the addresses of its Services and the pods behind them, also under a zone such as 10.in-addr.arpa.
	// +optional
	// +listType=map
	// +listMapKey=zone
	// +kubebuilder:validation:MaxItems=32
	ForwardZones []ForwardZone `json:"forwardZones,omitempty"`
}

// ForwardZone is a DNS zone and the servers that know it.
type ForwardZone struct {
	// zone is forwarded with every name under it: corp.example, or 10.in-addr.arpa for the names of the addresses in 10.0.0.0/8.
	// Of two zones that hold a name, the longer one gets it.
	// +required
	Zone Hostname `json:"zone,omitempty"`

	// upstreams are the zone's DNS servers, by address, alone or with a port, an IPv6 address then in brackets: 10.0.0.53, fd00::53, 10.0.0.53:5353 or [fd00::53]:5353.
	// Each query goes to one of them at random, and to the next one if that does not answer.
	// +required
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=15
	Upstreams []DNSUpstream `json:"upstreams,omitempty"`
}

// DNSUpstream is the address of a DNS server, on port 53 unless it names another.
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=47
// +kubebuilder:validation:XValidation:rule="self.matches('^([0-9][0-9.]*(:[1-9][0-9]{0,4})?|[0-9a-f:]+|[[][0-9a-f:]+[]]:[1-9][0-9]{0,4})$') && [self.find('[0-9]+[.][0-9.]+|[0-9a-f:]+')].all(a, isIP(a) && ip.isCanonical(a)) && (!self.matches(':[0-9]{5}$') || int(self.substring(self.lastIndexOf(':') + 1)) <= 65535)",message="must be an IP address in canonical form, alone or with a port, an IPv6 address then in brackets: 10.0.0.53, fd00::53, 10.0.0.53:5353 or [fd00::53]:5353"
// +kubebuilder:validation:XValidation:rule="[self.find('[0-9]+[.][0-9.]+|[0-9a-f:]+')].all(a, !isIP(a) || ip(a).isGlobalUnicast() || ip(a).family() == 4 && ip(a).isLinkLocalUnicast())",message="must be an address that the nodes can send a query to: not loopback, unspecified, multicast, broadcast or IPv6 link-local"
type DNSUpstream string

// Placement says where pods run, as pod validation takes it.
type Placement struct {
	// nodeSelector for every pod: label names and values.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) <= 317 && k.matches('^([a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]$') && (k.contains('/') ? size(k.split('/')[0]) <= 253 && size(k.split('/')[1]) <= 63 : size(k) <= 63))",message="a key must be a label name, such as app or example.com/app: at most 63 letters, digits, dashes, underscores and dots, a letter or digit at both ends, after an optional lowercase DNS name and a slash"
	NodeSelector map[string]LabelValue `json:"nodeSelector,omitempty"`

	// tolerations for every pod.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	Tolerations []Toleration `json:"tolerations,omitempty"`

	// priorityClassName for every pod, a lowercase DNS subdomain. While no PriorityClass has that name, no new pod is created.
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
	// timeWindow is the daily window in which a change of Lodia's own may start; it may finish after the window ends.
	// Without one, any time.
	// +optional
	TimeWindow MaintenanceWindow `json:"timeWindow,omitzero"`

	// autoUpdate opts into updates Lodia applies in the window.
	// +optional
	AutoUpdate *AutoUpdate `json:"autoUpdate,omitempty"`
}

// MaintenanceWindow is daily, from begin up to end in its time zone; it crosses midnight when end is before begin.
// +kubebuilder:validation:XValidation:rule="self.begin != self.end",message="begin and end must differ"
type MaintenanceWindow struct {
	// begin is HH:MM.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=5
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	Begin string `json:"begin,omitempty"`

	// end is HH:MM.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=5
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	End string `json:"end,omitempty"`

	// timeZone is an IANA time zone; UTC by default. One the operator's embedded zone database lacks is TimeZoneUnsupported.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	TimeZone string `json:"timeZone,omitempty"`
}

// AutoUpdate lists the updates Lodia applies on its own.
type AutoUpdate struct {
	// kubernetesVersion moves, in the window, to the newest patch of the running minor that this release of Lodia knows.
	// spec.version stays as written, and turning this off returns to it at once, a downgrade included.
	// +optional
	KubernetesVersion *bool `json:"kubernetesVersion,omitempty"`
}

// Health configures the protection of the tenant's workloads.
type Health struct {
	// holdControllerManager holds the controller manager's leader lease while most nodes of a tenant with two or more cannot reach the API, so nothing evicts their pods.
	// +optional
	// +kubebuilder:default=true
	HoldControllerManager *bool `json:"holdControllerManager,omitempty"`
}

// ServiceAccount configures ServiceAccount tokens.
// +kubebuilder:validation:XValidation:rule="!has(self.issuer) || !has(self.discovery)",message="set at most one of issuer and discovery: with discovery Public, Lodia makes the issuer"
type ServiceAccount struct {
	// issuer is the tokens' issuer, for a platform that serves the discovery documents itself; https://kubernetes.default.svc.<networking.clusterDomain> by default, as in every kubeadm cluster.
	// A change rolls the API server twice, and the issuer it replaces stays accepted for at least 366 days.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.matches('^https://([^]/?#@:[]+|[[][^][/?#@]+[]])(:[0-9]*)?(/[^?#]*)?$') && isURL(self)",message="must be an https URL without a user, a query or a fragment"
	Issuer string `json:"issuer,omitempty"`

	// discovery Public makes the issuer the operator's discovery URL with this ControlPlane's UID as its last segment, <discovery.url>/<metadata.uid>, whose discovery document and key set the operator publishes to anyone.
	// While the operator has no discovery URL, the API server keeps signing with the issuer it has, and APIServerReady says why (DiscoveryUnsupported).
	// +optional
	Discovery ServiceAccountDiscovery `json:"discovery,omitempty"`
}

// ServiceAccountDiscovery is who serves a ControlPlane's ServiceAccount issuer discovery to the world: Public, the operator.
// +kubebuilder:validation:Enum=Public
type ServiceAccountDiscovery string

// ServiceAccountDiscoveryPublic has the operator publish the issuer's discovery documents.
const ServiceAccountDiscoveryPublic ServiceAccountDiscovery = "Public"

// RestoreFrom names the Backup a new control plane starts from.
// The ControlPlane serves the Backup's data from the start, but runs no controller manager, and its ComponentCredentials get no token, until it is released and no ControlPlane with the Backup's source UID exists in the namespace.
type RestoreFrom struct {
	// backupRef names a Backup in the ControlPlane's namespace, never another tenant's.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="restoreFrom.backupRef is immutable"
	BackupRef LocalReference `json:"backupRef,omitzero"`

	// release is Pending until the owner has made sure nothing outside the cluster acts on the restored objects, then Released, for good.
	// +optional
	// +kubebuilder:default=Pending
	// +kubebuilder:validation:XValidation:rule="self == oldSelf || oldSelf == 'Pending'",message="restoreFrom.release moves only from Pending to Released"
	Release RestoreRelease `json:"release,omitempty"`
}

// RestoreRelease says whether a restored control plane may run its controller manager and give its ComponentCredentials tokens.
// +kubebuilder:validation:Enum=Pending;Released
type RestoreRelease string

const (
	// RestorePending keeps the controller manager stopped and the ComponentCredentials without a token.
	RestorePending RestoreRelease = "Pending"
	// RestoreReleased lets both go once the Backup's source is gone.
	RestoreReleased RestoreRelease = "Released"
)

// ControlPlaneStatus is what Lodia observed and did.
// +kubebuilder:validation:MinProperties=1
type ControlPlaneStatus struct {
	// conditions are what the parts of the control plane report; Ready is True while the cluster can be used.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=16
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the newest generation every readiness condition has been reported for.
	// +optional
	ObservedGeneration *int64 `json:"observedGeneration,omitempty"`

	// target is what Lodia rolls now.
	// +optional
	Target *Target `json:"target,omitempty"`

	// operatorRevision is the one of target once every part of the control plane has run it whole; absent from the grant of another revision until then.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	OperatorRevision string `json:"operatorRevision,omitempty"`

	// kubernetes is the version every component runs and the upgrade in progress.
	// +optional
	Kubernetes *KubernetesStatus `json:"kubernetes,omitempty"`

	// rehearsal is the minor step the condition Rehearsed is about.
	// +optional
	Rehearsal RehearsalStatus `json:"rehearsal,omitzero"`

	// components are the rollouts of the API server, the controller manager and the scheduler.
	// +optional
	Components *ComponentsStatus `json:"components,omitempty"`

	// serviceAccount is the ServiceAccount issuers the API server accepts.
	// +optional
	ServiceAccount ServiceAccountStatus `json:"serviceAccount,omitzero"`

	// addons is what Lodia last applied in full inside the tenant, the endpoint the tenant is rendered for, and the CAs that the tenant's own copies follow.
	// +optional
	Addons *AddonsStatus `json:"addons,omitempty"`

	// endpoint is where the control plane is reachable.
	// +optional
	Endpoint EndpointStatus `json:"endpoint,omitzero"`

	// certificatesNotAfter is the earliest expiry among the certificates that Lodia keeps in Secrets for this ControlPlane, its CAs among them.
	// It counts each Secret's own certificate and the newest complete etcd generation, and leaves out the replaced certificates in the CA bundles, the link behind a certificate, a kubelet signer that does not sign yet, and a previous etcd generation.
	// +optional
	CertificatesNotAfter *metav1.Time `json:"certificatesNotAfter,omitempty"`

	// datastore is the store in use.
	// +optional
	Datastore DatastoreStatus `json:"datastore,omitzero"`

	// snapshots is where this ControlPlane's continuous snapshots are.
	// Lodia writes it from the Etcd while one exists, and from the target of a restore's copy before that copy starts, keeps it while no Etcd exists, and removes it during the deletion once the prefix is found empty or kept.
	// +optional
	Snapshots SnapshotLocation `json:"snapshots,omitzero"`

	// restore is the restore this ControlPlane's data came from.
	// Lodia writes it and keeps it for the ControlPlane's life, with or without a store.
	// +optional
	Restore RestoreStatus `json:"restore,omitzero"`

	// memberRestore is the last etcd member that came back from the store's snapshots or empty; Lodia restarts the API server, then the controller manager and the scheduler, once for each.
	// The next one replaces it.
	// +optional
	MemberRestore MemberRestoreStatus `json:"memberRestore,omitzero"`

	// encryption is how far the API servers and the Secrets in etcd are with the file of encryption keys, Secret <ControlPlane>-encryption-config.
	// +optional
	Encryption EncryptionStatus `json:"encryption,omitzero"`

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

// Target is the state Lodia rolls towards now.
type Target struct {
	// version is the Kubernetes version the API server rolls to now: one minor at a time towards spec.version, and with maintenance.autoUpdate.kubernetesVersion the newest patch of that minor, moved in the window.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// operatorRevision is the operator revision this tenant may be rendered with: the operator's build version and a digest of its rendering configuration, compared for equality only.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	OperatorRevision string `json:"operatorRevision,omitempty"`

	// datastoreClass is the UID and generation of the DatastoreClass that status.datastore.classRef names which the Etcd may run: an edit of the class, or a class created again under its name, reaches the Etcd once it is granted, in the window.
	// +optional
	DatastoreClass DatastoreClassGeneration `json:"datastoreClass,omitzero"`

	// scheduleTime is when a change Lodia initiates may roll: while it waits for the window, the window's next start; while it waits for a slot of the fleet, the time from which it has waited for nothing else, which orders the queue.
	// +optional
	ScheduleTime *metav1.Time `json:"scheduleTime,omitempty"`
}

// KubernetesStatus is the running version and the upgrade in progress.
type KubernetesStatus struct {
	// version is the oldest of the versions the components and the addons report, and absent until all of them do.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// upgrade is present from the moment a version change starts, a patch moving the target or a minor step passing its preflight, until every component and the addons run target.version.
	// It ends early when spec.version goes back to the target's minor before the step has moved the target.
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
	// step is Rehearsal while a minor step is rehearsed on a copy of the API server, then Backup while its pre-upgrade Backup is taken, both before the target moves, then the first of the others not at the target yet.
	// +required
	Step UpgradeStep `json:"step,omitempty"`

	// startTime is when the version change started.
	// +required
	StartTime metav1.Time `json:"startTime,omitzero"`
}

// UpgradeStep is a step of a version change, in their order: the rehearsal and the pre-upgrade Backup of a minor step, then the API server, the controller manager and the scheduler, and the objects inside the tenant.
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

// ComponentsStatus is the rollout of each control plane component.
type ComponentsStatus struct {
	// apiServer is the rollout of the API server.
	// +optional
	APIServer ComponentStatus `json:"apiServer,omitzero"`
	// controllerManager is the rollout of the controller manager.
	// +optional
	ControllerManager ComponentStatus `json:"controllerManager,omitzero"`
	// scheduler is the rollout of the scheduler.
	// +optional
	Scheduler ComponentStatus `json:"scheduler,omitzero"`
}

// ServiceAccountStatus is the ServiceAccount issuers the API server accepts.
// +kubebuilder:validation:MinProperties=1
type ServiceAccountStatus struct {
	// issuers are the ServiceAccount issuers the API server accepts, the one it signs with first.
	// One it no longer signs with stays for at least 366 days, and a change of issuer adds none past 10.
	// Register <discovery.url>/<metadata.uid> with a cloud once it is listed, and remove it there once it leaves.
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

	// stoppedSigningTime is when Lodia found that no replica of the API server signs with url any more; absent on the issuer that signs and on one a change brings in.
	// +optional
	StoppedSigningTime *metav1.Time `json:"stoppedSigningTime,omitempty"`
}

// AddonsStatus is what Lodia last applied in full inside the tenant, the endpoint the granted operator revision has rendered the tenant for, and the CAs that the tenant's own copies follow.
// It can exist before the addons were ever applied in full, and has no version then.
type AddonsStatus struct {
	Rendered `json:",inline"`

	// endpoint is the status.endpoint that the objects inside the tenant name, cluster-info and kube-proxy's kubeconfig among them; after a move it follows status.endpoint once they are written.
	// +optional
	Endpoint EndpointStatus `json:"endpoint,omitzero"`

	// trustTime is the later lodia.io/restart-time of the two bundles that kube-system/extension-apiserver-authentication in the tenant holds, that of the client CAs in client-ca-file and that of the front proxy's CA in requestheader-client-ca-file.
	// Extension API servers learn from it whose certificates to accept; a CredentialRotation of the client CA, the request CA or the internal CAs ends with it.
	// +optional
	TrustTime *metav1.Time `json:"trustTime,omitempty"`

	// clusterCATime is the lodia.io/restart-time of the cluster CA bundle that the tenant has in cluster-info of kube-public, which kubeadm join reads, and in kube-root-ca.crt of kube-system; a CredentialRotation of the cluster CA ends with it.
	// The controller manager writes the second into every namespace, where pods read it, and Lodia looks at that of kube-system alone.
	// It reads the bundle only when it starts, so after a change the field follows once it has restarted.
	// +optional
	ClusterCATime *metav1.Time `json:"clusterCATime,omitempty"`

	// tunnelClient is the client certificate of the in-cluster tunnel that the nodes have, from Secret kube-system/apiserver-proxy-client in the tenant; absent without endpoint.gateway.
	// In a CredentialRotation of the internal CAs the old tunnel CA leaves five minutes after the nodes have a certificate of the new one.
	// +optional
	TunnelClient TunnelClientStatus `json:"tunnelClient,omitzero"`
}

// TunnelClientStatus names a client certificate of the in-cluster tunnel, and says since when the nodes have it.
type TunnelClientStatus struct {
	// hash is the SHA-256 of tls.crt of Secret <cp>-tunnel-client, in hexadecimal.
	// +required
	// +kubebuilder:validation:MinLength=64
	// +kubebuilder:validation:MaxLength=64
	Hash string `json:"hash,omitempty"`

	// since is when Lodia found the certificate in the tenant's Secret for the first time.
	// +required
	Since metav1.Time `json:"since,omitzero"`
}

// ComponentStatus counts one component's replicas, those its Deployment asks for, and says what all of them run.
type ComponentStatus struct {
	RolloutCount `json:",inline"`

	// version is the Kubernetes version that every replica of the component last ran.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// restartTime is the time of the last change of a Secret that every pod of the component has restarted for, which is the Secret's lodia.io/restart-time.
	// No older pod is left then, not even one that terminates.
	// It stays while no pod runs, and never goes back.
	// +optional
	RestartTime *metav1.Time `json:"restartTime,omitempty"`
}

// Rendered is the render of the addons that was last applied whole.
type Rendered struct {
	// version is the Kubernetes version of that render.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Version string `json:"version,omitempty"`

	// operatorRevision is the operator revision of that render.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	OperatorRevision string `json:"operatorRevision,omitempty"`
}

// EndpointStatus is where the control plane is reachable from outside the management cluster and from the tenant's pods.
// It is written whole once the API server's and konnectivity's public addresses exist; until then it is absent.
type EndpointStatus struct {
	// apiServer is the API server's public endpoint.
	// +required
	APIServer HostPort `json:"apiServer,omitzero"`

	// konnectivity is where konnectivity agents reach the konnectivity server.
	// +required
	Konnectivity HostPort `json:"konnectivity,omitzero"`

	// inCluster is where the tenant's pods reach the API server: the endpoint of its kubernetes Service, which Lodia writes.
	// +required
	// +kubebuilder:validation:XValidation:rule="isIP(self.host)",message="must be an IP address"
	InCluster HostPort `json:"inCluster,omitzero"`

	// tunnel is where apiserver-proxy reaches the API server for the tenant's pods; in gateway mode only.
	// +optional
	Tunnel HostPort `json:"tunnel,omitzero"`
}

// HostPort is a host and a port.
type HostPort struct {
	// host is an IP address, an IPv6 one without brackets, or a lowercase DNS name: labels of at most 63 characters, and not digits and dots alone.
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

// DatastoreStatus is the store the API server uses. Lodia writes it whole once the store exists.
type DatastoreStatus struct {
	// classRef is the DatastoreClass that every member of a dedicated etcd last ran; a first class, and one of another name, is there as soon as the Etcd names it.
	// +optional
	ClassRef DatastoreClassStatus `json:"classRef,omitzero"`

	RolloutCount `json:",inline"`
}

// SnapshotLocation is where snapshots are: a store, a bucket in it and a prefix in the bucket.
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

	// datastoreClassName is the DatastoreClass whose store and credentials the snapshots were written with, as the Etcd records it.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	DatastoreClassName string `json:"datastoreClassName,omitempty"`
}

// RestoreStatus is a completed restore from a Backup: Lodia writes it once the restored data is cleaned up and a full snapshot of it is in the store.
type RestoreStatus struct {
	// backupRef is the Backup restored.
	// +required
	BackupRef UIDReference `json:"backupRef,omitzero"`

	// sourceRef is the ControlPlane the Backup was taken of, which this one replaces: while one with its UID exists in the namespace, the controller manager does not run and no ComponentCredential gets a token.
	// +required
	SourceRef UIDReference `json:"sourceRef,omitzero"`

	// completionTime is when the restored data was cleaned up and snapshotted.
	// +required
	CompletionTime metav1.Time `json:"completionTime,omitzero"`
}

// MemberRestoreStatus is a member of the dedicated etcd that came back with a new data life: restored by etcd-backup-restore from the store's snapshots, at the revision of the last snapshot, or started empty.
type MemberRestoreStatus struct {
	// member is the member's name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Member string `json:"member,omitempty"`

	// detectionTime is when an operator replica found the new data life, up to about two minutes after it began, or one second after the detectionTime of the record it replaced when that is not earlier.
	// +required
	DetectionTime metav1.Time `json:"detectionTime,omitzero"`

	// from is Snapshots for a member restored from the store's snapshots, which lost the writes after the last snapshot, and Empty for one that started empty, which lost every write.
	// +required
	From MemberRestoreFrom `json:"from,omitempty"`

	// completionTime is when Lodia found the API server, the controller manager and the scheduler restarted for it, every replica of theirs; until then DatastoreReady says MemberRestored.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
}

// MemberRestoreFrom is what a member's new data life came from.
// +kubebuilder:validation:Enum=Snapshots;Empty
type MemberRestoreFrom string

const (
	// MemberRestoreFromSnapshots is a member restored from the store's snapshots: the writes etcd acknowledged after the last snapshot are lost.
	MemberRestoreFromSnapshots MemberRestoreFrom = "Snapshots"
	// MemberRestoreFromEmpty is a member that started empty: every write is lost.
	MemberRestoreFromEmpty MemberRestoreFrom = "Empty"
)

// EncryptionStatus is what Lodia found of the file of encryption keys on the API servers, and of the keys in etcd, at which it looks once a day.
// +kubebuilder:validation:MinProperties=1
type EncryptionStatus struct {
	// complete is the resourceVersion of Secret <ControlPlane>-encryption-config whose file lacks no key that a Secret in etcd needs; a Backup copies the keys of no other version.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Complete string `json:"complete,omitempty"`

	// loaded is the resourceVersion of that Secret whose complete file every API server has loaded.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Loaded string `json:"loaded,omitempty"`

	// rewritten is the resourceVersion of that Secret at which every Secret in etcd is on the first key of the file, the one that writes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Rewritten string `json:"rewritten,omitempty"`

	// missingKey is the name of a key that a Secret in etcd needs and the file lacks, or identity where the Secret is not encrypted; CertificatesReady is False until the newest copy of the file is back.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	MissingKey string `json:"missingKey,omitempty"`

	// waitsFor is what a rotation or a change of the provider waits for: a pod of the API server that has not loaded the file, a Secret that cannot be written again, an API server that writes slowly, a turn behind other ControlPlanes, or room in etcd.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	WaitsFor string `json:"waitsFor,omitempty"`
}

// RolloutCount counts a component's replicas or an etcd's members: how many its Deployment or its Etcd asks for, how many of them are ready, and how many run the current spec.
type RolloutCount struct {
	// desiredReplicas is how many the Deployment or the Etcd asks for.
	// +required
	// +kubebuilder:validation:Minimum=0
	DesiredReplicas *int32 `json:"desiredReplicas,omitempty"`

	// readyReplicas never exceeds desiredReplicas.
	// +required
	// +kubebuilder:validation:Minimum=0
	ReadyReplicas *int32 `json:"readyReplicas,omitempty"`

	// updatedReplicas run the current spec and are available, where a Deployment's counts every replica of the current spec; absent until the controllers that roll them out have taken up the last change.
	// +optional
	// +kubebuilder:validation:Minimum=0
	UpdatedReplicas *int32 `json:"updatedReplicas,omitempty"`
}

// DatastoreClassStatus is a DatastoreClass at the generation that every member of etcd last ran.
type DatastoreClassStatus struct {
	// name is the DatastoreClass's name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	DatastoreClassGeneration `json:",inline"`
}

// DatastoreClassGeneration is a generation of one DatastoreClass: a class deleted and created again under its name has another UID, and starts again at generation 1.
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

	// ready never exceeds total.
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

	// truncated is true when Lodia stopped listing the Nodes at a bound: total and ready count what it read, and outdatedKubelets and oldestKubeletVersion are absent.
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
	// lastHandled is the value of the annotation lodia.io/maintain-requested-at that Lodia acted on last; a value longer than this field holds is not handled.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	LastHandled string `json:"lastHandled,omitempty"`

	// settlingStartTime is when Lodia first found the change it started in the tenant's slot of the fleet no longer rolling; the slot is kept for a settling time after it.
	// +optional
	SettlingStartTime *metav1.Time `json:"settlingStartTime,omitempty"`

	// slotAcquireTime is when the change Lodia started took a slot of the fleet: the tenant holds the slot while this is present, until the change settles or the ControlPlane is deleted.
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
