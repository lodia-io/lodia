---
description: "Every field of Lodia's objects: ControlPlane, DatastoreClass, Backup, CredentialRotation, KubeconfigRequest and ComponentCredential."
---

# API

The fields of Lodia's objects, as `kubectl explain` prints them.
A field is optional unless it is marked **required**.
Here and in Lodia's messages, a cluster that Lodia runs is a tenant.

<!-- Written by `make generate` from the comments in api/v1alpha1. -->


## ControlPlane

ControlPlane is one tenant cluster's control plane: an API server with its konnectivity server, a controller manager, a scheduler and a datastore, running as pods in this namespace.

| Field | Type | |
| --- | --- | --- |
| `spec` **required** | [ControlPlaneSpec](#controlplanespec) | The desired state of the control plane. |
| `status` | [ControlPlaneStatus](#controlplanestatus) | What Lodia observed and did. |

### ControlPlaneSpec

ControlPlaneSpec is what the owner of the cluster wants.

| Field | Type | |
| --- | --- | --- |
| `version` **required** | string | The Kubernetes version, vMAJOR.MINOR.PATCH, any patch of a minor Lodia runs. Lodia upgrades one minor at a time towards it. The minor may go back to that of status.target.version, which gives up a step that has not moved the target yet, and never below it. |
| `highAvailability` | [HighAvailability](#highavailability) | Runs every component with more than one replica, spread by FailureTolerance, and etcd with three members. |
| `datastoreClassName` | string | Names the DatastoreClass the tenant's own etcd is built from; absent, the default class. |
| `endpoint` **required** | [Endpoint](#endpoint) | How nodes, people and pods reach the API server. |
| `networking` **required** | [Networking](#networking) | Holds the tenant cluster's address ranges. |
| `apiServer` | [APIServer](#apiserver) | Configures kube-apiserver. |
| `controllerManager` | [Component](#component) | Configures kube-controller-manager. |
| `scheduler` | [Scheduler](#scheduler) | Configures kube-scheduler. |
| `addons` | [Addons](#addons) | Configures what Lodia runs inside the tenant cluster. |
| `placement` | [Placement](#placement) | Says where this control plane's pods run, but for etcd's, which follow the DatastoreClass's placement. They leave a lost node 10 seconds after Kubernetes has tainted it, unless a toleration here tolerates that taint, node.kubernetes.io/not-ready or node.kubernetes.io/unreachable. |
| `maintenance` | [Maintenance](#maintenance) | When Lodia may roll what it starts itself: a release of its own, a patch update or an edit of the DatastoreClass. An edit of spec rolls at once, and a waiting release with it. |
| `health` | [Health](#health) | Configures how Lodia protects the tenant's workloads. |
| `serviceAccount` | [ServiceAccount](#serviceaccount) | Configures the tokens the API server issues. |
| `restoreFrom` | [RestoreFrom](#restorefrom) | Starts the datastore from a Backup, whose source this ControlPlane replaces; set only at creation. The restored cluster has new CAs, so its nodes join again and old kubeconfigs stop working. |
| `paused` | boolean | Stops Lodia's work here, a deletion included; everything keeps running, and KubeconfigRequests and ComponentCredentials are still served. Nothing renews certificates or holds the controller manager meanwhile: in gateway mode every pod of the tenant loses its API 30 days after the renewal time of the tunnel's client certificate. |

### HighAvailability

HighAvailability is the failure a control plane survives.

| Field | Type | |
| --- | --- | --- |
| `failureTolerance` **required** | [FailureTolerance](#failuretolerance) | Node, replicas spread over nodes, or Zone, over zones by topology.kubernetes.io/zone too. etcd needs three nodes, or three zones, and a replica without a place stays Pending. It cannot change once set; highAvailability can be removed. One of Node, Zone. |

### FailureTolerance

FailureTolerance is the failure domain replicas are spread across.

### Endpoint

Endpoint is exactly one of Gateway, LoadBalancer and NodePort.
It cannot change but for the load balancer's annotations, source ranges and traffic policy and konnectivity's annotations.

| Field | Type | |
| --- | --- | --- |
| `gateway` | [GatewayEndpoint](#gatewayendpoint) | Attaches routes to a shared Gateway that routes by SNI. |
| `loadBalancer` | [LoadBalancerEndpoint](#loadbalancerendpoint) | Creates two Services of type LoadBalancer for this control plane, the API server's on 443 and konnectivity's on 8132. |
| `nodePort` | [NodePortEndpoint](#nodeportendpoint) | Creates two Services of type NodePort, reached at the address of one node of the management cluster; for development, since the joined nodes are cut off once that node is gone. |

### GatewayEndpoint

GatewayEndpoint is a shared Gateway and the hostnames this control plane takes on it.

| Field | Type | |
| --- | --- | --- |
| `parentRef` **required** | [ParentReference](#parentreference) | The Gateway with a TLS passthrough listener. |
| `hostnames` **required** | [GatewayHostnames](#gatewayhostnames) | The names routed to this control plane; the platform's DNS points each of them at the Gateway. |

### ParentReference

ParentReference names a Gateway and one of its listeners.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | name of the Gateway. |
| `namespace` **required** | string | namespace of the Gateway. |
| `sectionName` **required** | string | The listener's name, required since a route without it lands on every listener its hostname fits. |

### GatewayHostnames

GatewayHostnames are the SNI names of one control plane.

| Field | Type | |
| --- | --- | --- |
| `apiServer` **required** | [Hostname](#hostname) | The public API hostname. |
| `konnectivity` **required** | [Hostname](#hostname) | Where konnectivity agents connect. |
| `tunnel` **required** | [Hostname](#hostname) | The hostname apiserver-proxy on every node dials, inside TLS, for the tenant's pods to reach their API server. |

### Hostname

Hostname is a lowercase DNS name: labels of at most 63 characters, and not digits and dots alone, which read as an IP address.

### LoadBalancerEndpoint

LoadBalancerEndpoint configures the control plane's two LoadBalancer Services, the API server's and konnectivity's.

| Field | Type | |
| --- | --- | --- |
| `host` | [EndpointHost](#endpointhost) | The address this tenant is reached at, which the platform owns and points at its load balancer: an IP address the load balancer itself reports, or a DNS name. Absent, it is the load balancer's own, and one made again with another address cuts off every joined node. |
| `loadBalancerClass` | string | The loadBalancerClass of both Services. |
| `loadBalancerSourceRanges` | list of [CIDR](#cidr) | loadBalancerSourceRanges limit who may connect to either load balancer. They must hold the nodes, and the management cluster, whose probes decide Reachable. |
| `externalTrafficPolicy` | string | That of the API server's Service alone, Cluster by default. Local keeps the caller's address, which the audit log then names, where the load balancer passes it on. Under it only nodes with an API server take connections, so set highAvailability, and a load balancer that checks the nodes. One of Cluster, Local. |
| `annotations` | map of string to string | Added to the API server's Service alone; what konnectivity's load balancer needs too, such as an internal scheme, goes into konnectivity.annotations. |
| `konnectivity` | [KonnectivityLoadBalancer](#konnectivityloadbalancer) | Configures the load balancer of konnectivity's own Service, &lt;ControlPlane&gt;-konnectivity, which the agents dial; its loadBalancerClass and loadBalancerSourceRanges are the ones above. |

### EndpointHost

EndpointHost is an IP address, unicast, neither loopback nor link-local, in canonical form, or a lowercase DNS name.

### CIDR

CIDR is an IPv4 or IPv6 network in CIDR notation, with no bits set beyond its prefix length.

### KonnectivityLoadBalancer

KonnectivityLoadBalancer configures konnectivity's load balancer.

| Field | Type | |
| --- | --- | --- |
| `host` | [EndpointHost](#endpointhost) | The address the agents dial, which the platform owns and points at konnectivity's load balancer, host above where both share an address; absent, the load balancer's own, and the endpoint waits for it. |
| `annotations` | map of string to string | Added to konnectivity's Service. |

### NodePortEndpoint

NodePortEndpoint has no settings yet.

### Networking

Networking holds the tenant cluster's address ranges.
The service and pod ranges must not overlap.

| Field | Type | |
| --- | --- | --- |
| `serviceCIDRs` **required** | list of [CIDR](#cidr) | The ranges Services get addresses from: one, or one of each IP family. The first address of the first range is the kubernetes Service, the tenth CoreDNS. |
| `podCIDRs` **required** | list of [CIDR](#cidr) | The ranges node CIDRs are allocated from: one, or one of each IP family. A node gets a /24 of IPv4 or a /64 of IPv6, unless controllerManager.extraArgs sets another mask, so a /16 ends at 256 nodes. |
| `clusterDomain` | [Hostname](#hostname) | The cluster's DNS domain. Default: `cluster.local`. |

### APIServer

APIServer configures kube-apiserver.

| Field | Type | |
| --- | --- | --- |
| `replicas` | integer | replicas of the API server; 1 by default, 2 with high availability. Only with it does each need a node of its own; without it several may share one. At least 1. At most 5. |
| `certSANs` | list of [Hostname](#hostname) | Extra names on the API server's serving certificate. |
| `advertiseAddress` | string | The address apiserver-proxy owns on every node, which it does in gateway mode and in loadBalancer mode unless endpoint.loadBalancer.host is an IP address, and is set nowhere else: 240.0.0.1 by default when the first service range is IPv4, and required when it is IPv6. It cannot change. |
| `authentication` | [Authentication](#authentication) | Configures structured authentication; the anonymous section is Lodia's. |
| `audit` | [Audit](#audit) | Records the API server's requests by its policy to the log of the container audit of each of its pods; absent, nothing is recorded. |
| `admission` | [Admission](#admission) | Configures the admission plugins EventRateLimit and PodSecurity; absent, kube-apiserver runs with their defaults, the first off. |
| `encryption` | [Encryption](#encryption) | Configures the encryption of Secrets at rest, and an absent one counts as secretbox. Where its provider changes, the new one writes after 25 hours, or at once after a change back whose key your copies have already, and every Secret is written again with it. A CredentialRotation of EncryptionKey with a gracePeriodSeconds of 0 beside the change has it write sooner. |
| `extraArgs` | list of [Arg](#arg) | Flags passed to kube-apiserver as written. The schema refuses those Lodia sets or relies on and those that name a file; one kube-apiserver refuses makes its new pods exit, which APIServerReady names. enable-admission-plugins and api-audiences add to Lodia's own values. featureGates sets feature-gates. |
| `featureGates` | map of string to boolean | Passed to kube-apiserver, each under its gate's bare name. A gate that needs an alpha or beta API needs that API in extraArgs' runtime-config too, or kube-apiserver may never become ready. |
| `resources` | [Resources](#resources) | resources merge by name over the operator's defaults.resources for the component's container. |

### Authentication

Authentication is the part of kube-apiserver's AuthenticationConfiguration a tenant sets; the anonymous section is Lodia's.

| Field | Type | |
| --- | --- | --- |
| `jwt` | list of [JWTAuthenticator](#jwtauthenticator) | JWT authenticators, kube-apiserver's apiserver.config.k8s.io/v1 JWTAuthenticator field for field. Lodia adds a rule to each: a token whose user or group begins with system: or lodia: is refused. |

### JWTAuthenticator

JWTAuthenticator accepts the tokens of one issuer.

| Field | Type | |
| --- | --- | --- |
| `issuer` **required** | [Issuer](#issuer) | Where the tokens come from and whom they are for. |
| `claimValidationRules` | list of [ClaimValidationRule](#claimvalidationrule) | Claims a token must hold, or CEL expressions on its claims that must be true. |
| `claimMappings` **required** | [ClaimMappings](#claimmappings) | claimMappings say which claims become the user. |
| `userValidationRules` | list of [UserValidationRule](#uservalidationrule) | CEL expressions on the user that must be true. |

### Issuer

Issuer is where the tokens come from and whom they are for.

| Field | Type | |
| --- | --- | --- |
| `url` **required** | string | The issuer, the iss claim of its tokens. |
| `discoveryURL` | string | Where the discovery document is fetched from, when not under url. |
| `certificateAuthority` | string | The PEM bundle the issuer's serving certificate is verified against; the API server image's roots when empty. |
| `audiences` **required** | list of string | The aud values a token may carry. |
| `audienceMatchPolicy` | string | MatchAny, required with more than one audience. An empty one is the same as none. One of "", MatchAny. |
| `egressSelectorType` | string | cluster, where the API server reaches the issuer from the tenant's nodes, so nobody signs in before the first node joins, or controlplane, where it dials the issuer from its own pod: a private address then needs a rule of the operator's network.apiServerEgress. An empty one is cluster. Default: `cluster`. One of "", cluster, controlplane. |

### ClaimValidationRule

ClaimValidationRule is a claim a token must hold, or a CEL expression on its claims that must be true.

| Field | Type | |
| --- | --- | --- |
| `claim` | string | The name of a required claim. |
| `requiredValue` | string | The value of a required claim. |
| `expression` | string | A CEL expression on the token's claims that must return true. |
| `message` | string | The error message when expression returns false. |

### ClaimMappings

ClaimMappings say which claims become the user.

| Field | Type | |
| --- | --- | --- |
| `username` **required** | [PrefixedClaimOrExpression](#prefixedclaimorexpression) | Where the user's name comes from. |
| `groups` | [PrefixedClaimOrExpression](#prefixedclaimorexpression) | Where the user's groups come from. |
| `uid` | [ClaimOrExpression](#claimorexpression) | Where the user's uid comes from. |
| `extra` | list of [ExtraMapping](#extramapping) | The user's extra attributes, each from a CEL expression. |

### PrefixedClaimOrExpression

PrefixedClaimOrExpression is a claim with a prefix, or a CEL expression.

| Field | Type | |
| --- | --- | --- |
| `claim` | string | The JWT claim to use. |
| `prefix` | string | Prepended to the claim's value; required with claim, and it may be empty. |
| `expression` | string | A CEL expression on the token's claims. |

### ClaimOrExpression

ClaimOrExpression is a claim or a CEL expression.

| Field | Type | |
| --- | --- | --- |
| `claim` | string | The JWT claim to use. |
| `expression` | string | A CEL expression on the token's claims. |

### ExtraMapping

ExtraMapping is an extra attribute of the user, from a CEL expression.

| Field | Type | |
| --- | --- | --- |
| `key` **required** | string | The extra attribute's key, a lowercase domain-prefixed path. |
| `valueExpression` **required** | string | A CEL expression that produces the attribute's string or string array value. |

### UserValidationRule

UserValidationRule is a CEL expression on the user that must be true.

| Field | Type | |
| --- | --- | --- |
| `expression` **required** | string | A CEL expression on the user that must return true. |
| `message` | string | The error message when expression returns false. |

### Audit

Audit configures the API server's audit log.

| Field | Type | |
| --- | --- | --- |
| `policy` **required** | [AuditPolicy](#auditpolicy) | The audit policy the API server records requests by: kube-apiserver's audit.k8s.io/v1 Policy field for field, without its object metadata. |

### AuditPolicy

AuditPolicy is kube-apiserver's audit.k8s.io/v1 Policy.

| Field | Type | |
| --- | --- | --- |
| `rules` **required** | list of [AuditPolicyRule](#auditpolicyrule) | rules give a request the level of the first that matches it, None when none does. |
| `omitStages` | list of [AuditStage](#auditstage) | The stages no event is recorded at, beside each rule's own. One of RequestReceived, ResponseStarted, ResponseComplete, Panic. |
| `omitManagedFields` | boolean | Leaves the managed fields out of the request and response bodies an event records, unless a rule says otherwise. |

### AuditPolicyRule

AuditPolicyRule gives the requests it matches a level.

| Field | Type | |
| --- | --- | --- |
| `level` **required** | [AuditLevel](#auditlevel) | What an event of a request the rule matches records: None, nothing; Metadata, who asked for what; Request, the request's body too; RequestResponse, both bodies. The body of a Secret holds its values. One of None, Metadata, Request, RequestResponse. |
| `users` | list of string | The names of the users the rule matches, every user when empty. |
| `userGroups` | list of string | The groups whose members the rule matches, every group when empty. |
| `verbs` | list of string | verbs the rule matches, every verb when empty. |
| `resources` | list of [AuditGroupResources](#auditgroupresources) | resources the rule matches, every resource of every group when empty. |
| `namespaces` | list of string | namespaces the rule matches, "" matching resources outside any namespace, and every namespace when empty. |
| `nonResourceURLs` | list of string | The paths outside the API the rule matches, each * or a path that starts with / and may end with *. |
| `omitStages` | list of [AuditStage](#auditstage) | The stages no event of a request the rule matches is recorded at, beside the policy's. One of RequestReceived, ResponseStarted, ResponseComplete, Panic. |
| `omitManagedFields` | boolean | Says for the requests the rule matches, when set, what the policy's omitManagedFields says for the others. |

### AuditLevel

AuditLevel is what an event records: None, nothing; Metadata, the request's metadata; Request, its body too; RequestResponse, the response's body too.

### AuditGroupResources

AuditGroupResources are resources of one API group.

| Field | Type | |
| --- | --- | --- |
| `group` | string | The resources' API group, empty for the core group. |
| `resources` | list of string | resources the rule matches in the group: pods, pods/log for a subresource, * for every resource and subresource, pods/* for every subresource of pods and */scale for every scale subresource; every resource of the group when empty. |
| `resourceNames` | list of string | The names of the objects the rule matches, which need resources, every object when empty. |

### AuditStage

AuditStage is a stage of a request an event is recorded at.

### Admission

Admission configures the admission plugins of kube-apiserver that read a configuration, one field for each.

| Field | Type | |
| --- | --- | --- |
| `eventRateLimit` | [EventRateLimit](#eventratelimit) | Turns on the plugin EventRateLimit, which refuses the Events above its limits; absent, the plugin is off. It counts the Events of the core API group, and none that a client writes through events.k8s.io. |
| `podSecurity` | [PodSecurity](#podsecurity) | Configures the plugin PodSecurity, which is on by default; absent, only the labels of a namespace hold its pods to a level. |

### EventRateLimit

EventRateLimit is the configuration of kube-apiserver's plugin of the same name, field for field.

| Field | Type | |
| --- | --- | --- |
| `limits` **required** | list of [EventLimit](#eventlimit) | The limits, each on another count of Events; an Event has to pass all of them. Each API server counts by itself, so more replicas let more Events through. |

### EventLimit

EventLimit is a limit on the Events that share a bucket.

| Field | Type | |
| --- | --- | --- |
| `type` **required** | [EventLimitType](#eventlimittype) | What has a bucket of its own: Server, the whole API server; Namespace, each namespace; User, each user; SourceAndObject, each pair of an Event's source and the object it is about. One of Server, Namespace, User, SourceAndObject. |
| `qps` **required** | integer | How many Events a second a bucket gains, up to its burst. At least 1. At most 2147483647. |
| `burst` **required** | integer | How many Events a full bucket lets through at once. At least 1. At most 2147483647. |
| `cacheSize` | integer | How many buckets the API server keeps, 4096 by default. One that it drops is full again when its next Event comes. At least 1. At most 65536. |

### EventLimitType

EventLimitType is what has a bucket of its own.

### PodSecurity

PodSecurity is the configuration of kube-apiserver's plugin of the same name, field for field.

| Field | Type | |
| --- | --- | --- |
| `defaults` | [PodSecurityDefaults](#podsecuritydefaults) | defaults hold the pods of a namespace without a pod-security.kubernetes.io label for that mode. |
| `exemptions` | [PodSecurityExemptions](#podsecurityexemptions) | exemptions name the pods that are checked in no mode, whatever the labels of their namespace. The namespace kube-system is always among them, since the cluster's own pods run there. |

### PodSecurityDefaults

PodSecurityDefaults are the level of the Pod Security Standards for each mode, and the minor whose standards they are.
The API server writes kube-apiserver's own defaults, privileged and latest, into the fields that are left out.

| Field | Type | |
| --- | --- | --- |
| `enforce` | [PodSecurityLevel](#podsecuritylevel) | The level below which a pod is refused. Default: `privileged`. One of privileged, baseline, restricted. |
| `enforceVersion` | [PodSecurityVersion](#podsecurityversion) | The minor whose standards enforce holds pods to. Default: `latest`. |
| `audit` | [PodSecurityLevel](#podsecuritylevel) | The level below which the audit log's event of a pod or a workload says so. Default: `privileged`. One of privileged, baseline, restricted. |
| `auditVersion` | [PodSecurityVersion](#podsecurityversion) | The minor whose standards audit holds pods to. Default: `latest`. |
| `warn` | [PodSecurityLevel](#podsecuritylevel) | The level below which whoever writes a pod or a workload gets a warning. Default: `privileged`. One of privileged, baseline, restricted. |
| `warnVersion` | [PodSecurityVersion](#podsecurityversion) | The minor whose standards warn holds pods to. Default: `latest`. |

### PodSecurityLevel

PodSecurityLevel is a level of the Pod Security Standards: privileged takes every pod, baseline none with a known way to more privileges, and restricted only pods that follow today's hardening.

### PodSecurityVersion

PodSecurityVersion is a Kubernetes minor such as v1.38, or latest, the API server's own.

### PodSecurityExemptions

PodSecurityExemptions name pods by who creates them, by their namespace and by their RuntimeClass.

| Field | Type | |
| --- | --- | --- |
| `usernames` | list of string | The users whose own requests are not checked. A pod that a controller creates is that controller's request, not the user's who wrote the workload. |
| `namespaces` | list of string | The namespaces whose pods are not checked, kube-system beside those named. |
| `runtimeClasses` | list of string | The RuntimeClasses whose pods are not checked. |

### Encryption

Encryption is how Secrets are encrypted in the datastore.

| Field | Type | |
| --- | --- | --- |
| `provider` | [EncryptionProvider](#encryptionprovider) | secretbox or aescbc, which encrypt Secrets with a key Lodia makes, or identity, which stores them unencrypted. Default: `secretbox`. One of identity, secretbox, aescbc. |

### EncryptionProvider

EncryptionProvider is an encryption at rest provider.

### Arg

Arg is a flag of a component and its value.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | The flag's name as the component spells it, without the dashes in front. |
| `value` **required** | [FlagValue](#flagvalue) | The flag's value, passed as written. |

### FlagValue

FlagValue is a flag's value as a component reads it.

### Resources

Resources are a container's requests and limits of cpu, memory and ephemeral-storage, as pod validation takes them.
They merge over the operator's defaults.resources by name: a name set here, in requests or limits, takes this request and limit of that name together in place of the default's, and a name left out keeps the default's.

| Field | Type | |
| --- | --- | --- |
| `requests` | map of string to [Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#quantity-resource-core) | What the container is scheduled by. |
| `limits` | map of string to [Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#quantity-resource-core) | The most the container may use. A limit without a request becomes the request too, as Kubernetes defaults it. |

### Component

Component configures kube-controller-manager.

| Field | Type | |
| --- | --- | --- |
| `extraArgs` | list of [Arg](#arg) | Flags passed to the component as written. The schema refuses those Lodia sets or relies on and those that name a file. controllers adds to Lodia's list: with -csrapproving a platform approves the kubelets' certificates itself. cluster-signing-duration, 720h by default, can only shorten their life. featureGates sets feature-gates. |
| `featureGates` | map of string to boolean | Passed to the component, each under its gate's bare name and set to the same value in apiServer.featureGates. If runtime-config there does not turn on the API a gate needs, its controllers stand still and no condition says so. |
| `resources` | [Resources](#resources) | resources merge by name over the operator's defaults.resources for the component's container. |

### Scheduler

Scheduler configures kube-scheduler.

| Field | Type | |
| --- | --- | --- |
| `extraArgs` | list of [Arg](#arg) | Flags passed to kube-scheduler as written. The schema refuses those Lodia sets or relies on, those that name a file, and those kube-scheduler ignores beside the configuration file Lodia passes. featureGates sets feature-gates. |
| `featureGates` | map of string to boolean | Passed to kube-scheduler, each under its gate's bare name. A gate that needs an alpha or beta API needs that API in apiServer.extraArgs' runtime-config too, or kube-scheduler never becomes ready. |
| `resources` | [Resources](#resources) | resources merge by name over the operator's defaults.resources for the component's container. |
| `nodeResourcesFit` | [NodeResourcesFit](#noderesourcesfit) | Configures the plugin of that name on the default profile, the one of the pods that name no scheduler. A change rolls the scheduler's pods, and no other component's. |

### NodeResourcesFit

NodeResourcesFit configures kube-scheduler's NodeResourcesFit plugin on its default profile.

| Field | Type | |
| --- | --- | --- |
| `scoringStrategy` **required** | [ScoringStrategy](#scoringstrategy) | How the plugin scores the nodes a pod fits on, for the pods that run under the default scheduler. |

### ScoringStrategy

ScoringStrategy is the field of kube-scheduler's NodeResourcesFitArgs of the same name, field for field but for RequestedToCapacityRatio and its shape, which it leaves out
(https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/kube-scheduler/config/v1/types_pluginargs.go#L143-L148, https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/kube-scheduler/config/v1/types_pluginargs.go#L196-L219).

| Field | Type | |
| --- | --- | --- |
| `type` **required** | [ScoringStrategyType](#scoringstrategytype) | LeastAllocated, which prefers the nodes with the most of the resources left and spreads pods across nodes, kube-scheduler's default, or MostAllocated, which prefers the nodes with the least of the resources left and packs pods onto fewer nodes. The scheduler's default spreading of one workload's replicas is scored beside either and can outweigh it. One of LeastAllocated, MostAllocated. |
| `resources` | list of [ScoringResource](#scoringresource) | The resources whose use a node's score counts, each with a weight against the others; cpu and memory, each at weight 1, by default. A resource other than cpu, memory and ephemeral-storage weighs nothing for a pod that does not request it. |

### ScoringStrategyType

ScoringStrategyType is how NodeResourcesFit scores a node: LeastAllocated, by the share of each resource it has left; MostAllocated, by the share it has taken.

### ScoringResource

ScoringResource is a resource a node's score counts, and its weight.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | The resource's name, as a pod's request names it: cpu, memory, ephemeral-storage or an extended resource such as nvidia.com/gpu. |
| `weight` | integer | The resource's weight against the others', 1 to 100. The API server writes 1 when the field is left out. Default: `1`. At least 1. At most 100. |

### Addons

Addons are the components Lodia runs inside the tenant cluster.

| Field | Type | |
| --- | --- | --- |
| `konnectivity` | [Konnectivity](#konnectivity) | Configures the tunnel between the control plane and the nodes. |
| `kubeProxy` | [KubeProxy](#kubeproxy) | Configures kube-proxy. |
| `coreDNS` | [CoreDNS](#coredns) | Configures cluster DNS. |

### Konnectivity

Konnectivity configures konnectivity-server and its agents.

| Field | Type | |
| --- | --- | --- |
| `version` | string | Pins the konnectivity version across a Kubernetes upgrade; absent follows the version table. |
| `agent` | [KonnectivityAgent](#konnectivityagent) | Configures the agents in the tenant. |

### KonnectivityAgent

KonnectivityAgent configures how agents run.

| Field | Type | |
| --- | --- | --- |
| `mode` | [AgentMode](#agentmode) | DaemonSet, an agent per node, or Deployment. Default: `DaemonSet`. One of DaemonSet, Deployment. |
| `replicas` | integer | replicas of the Deployment mode; 1 by default. At least 1. At most 10. |

### AgentMode

AgentMode is how konnectivity agents run.

### KubeProxy

KubeProxy configures kube-proxy.

| Field | Type | |
| --- | --- | --- |
| `enabled` | boolean | False for CNIs that replace kube-proxy. Default: `true`. |
| `mode` | [ProxyMode](#proxymode) | iptables or nftables. Default: `iptables`. One of iptables, nftables. |
| `healthzBindAddress` | string | The IP address and the port kube-proxy serves its health check on, as kube-proxy takes them, an IPv6 address in brackets: beyond loopback for cloud load balancers; 127.0.0.1:10256 by default. |
| `conntrack` | [KubeProxyConntrack](#kubeproxyconntrack) | Configures kube-proxy's connection tracking. |

### ProxyMode

ProxyMode is kube-proxy's mode.

### KubeProxyConntrack

KubeProxyConntrack is kube-proxy's conntrack configuration.

| Field | Type | |
| --- | --- | --- |
| `maxPerCore` | integer | Kube-proxy's conntrack.maxPerCore, the connections tracked per CPU core; 0 leaves the node's nf_conntrack_max as it is. Unset means kube-proxy's default. At least 0. |

### CoreDNS

CoreDNS configures cluster DNS.

| Field | Type | |
| --- | --- | --- |
| `enabled` | boolean | False when the tenant brings its own DNS, which must answer at the tenth address of the first service range, where every kubelet sends its pods. Default: `true`. |
| `replicas` | integer | replicas of CoreDNS. Default: `2`. At least 1. At most 10. |
| `forwardZones` | list of [ForwardZone](#forwardzone) | The DNS zones that CoreDNS asks other DNS servers for, such as those of a company's own network. The queries leave from the tenant's nodes, so each server has to be reachable from them. The cluster still answers for its own names and for the addresses of its Services and the pods behind them, also under a zone such as 10.in-addr.arpa. |

### ForwardZone

ForwardZone is a DNS zone and the servers that know it.

| Field | Type | |
| --- | --- | --- |
| `zone` **required** | [Hostname](#hostname) | Forwarded with every name under it: corp.example, or 10.in-addr.arpa for the names of the addresses in 10.0.0.0/8. Of two zones that hold a name, the longer one gets it. |
| `upstreams` **required** | list of [DNSUpstream](#dnsupstream) | The zone's DNS servers, by address, alone or with a port, an IPv6 address then in brackets: 10.0.0.53, fd00::53, 10.0.0.53:5353 or [fd00::53]:5353. Each query goes to one of them at random, and to the next one if that does not answer. |

### DNSUpstream

DNSUpstream is the address of a DNS server, on port 53 unless it names another.

### Placement

Placement says where pods run, as pod validation takes it.

| Field | Type | |
| --- | --- | --- |
| `nodeSelector` | map of string to [LabelValue](#labelvalue) | nodeSelector for every pod: label names and values. |
| `tolerations` | list of [Toleration](#toleration) | tolerations for every pod. |
| `priorityClassName` | string | priorityClassName for every pod, a lowercase DNS subdomain. While no PriorityClass has that name, no new pod is created. |

### LabelValue

LabelValue is a label's value: empty, or at most 63 alphanumerics, dashes, underscores and dots that begin and end with an alphanumeric.

### Toleration

Toleration is a pod's toleration as pod validation takes it, without the operators Lt and Gt.

| Field | Type | |
| --- | --- | --- |
| `key` | string | The taint's key, a label's name; without it, and with operator Exists, the toleration matches every taint. |
| `operator` | string | Equal, the taint's value equal to value, or Exists, any value; Equal by default. One of Equal, Exists. |
| `value` | [LabelValue](#labelvalue) | The taint's value that operator Equal matches. |
| `effect` | string | The taint's effect, NoSchedule, PreferNoSchedule or NoExecute; without it the toleration matches every effect. One of NoSchedule, PreferNoSchedule, NoExecute. |
| `tolerationSeconds` | integer | How long a pod stays on a node tainted NoExecute; without it, for as long as the taint. |

### Maintenance

Maintenance is when Lodia may roll the changes it initiates.

| Field | Type | |
| --- | --- | --- |
| `timeWindow` | [MaintenanceWindow](#maintenancewindow) | The daily window in which a change of Lodia's own may start; it may finish after the window ends. Without one, any time. |
| `autoUpdate` | [AutoUpdate](#autoupdate) | Opts into updates Lodia applies in the window. |

### MaintenanceWindow

MaintenanceWindow is daily, from begin up to end in its time zone; it crosses midnight when end is before begin.

| Field | Type | |
| --- | --- | --- |
| `begin` **required** | string | HH:MM. |
| `end` **required** | string | HH:MM. |
| `timeZone` | string | An IANA time zone; UTC by default. One the operator's embedded zone database lacks is TimeZoneUnsupported. |

### AutoUpdate

AutoUpdate lists the updates Lodia applies on its own.

| Field | Type | |
| --- | --- | --- |
| `kubernetesVersion` | boolean | kubernetesVersion moves, in the window, to the newest patch of the running minor that this release of Lodia knows. spec.version stays as written, and turning this off returns to it at once, a downgrade included. |

### Health

Health configures the protection of the tenant's workloads.

| Field | Type | |
| --- | --- | --- |
| `holdControllerManager` | boolean | Holds the controller manager's leader lease while most nodes of a tenant with two or more cannot reach the API, so nothing evicts their pods. Default: `true`. |

### ServiceAccount

ServiceAccount configures ServiceAccount tokens.

| Field | Type | |
| --- | --- | --- |
| `issuer` | string | The tokens' issuer, for a platform that serves the discovery documents itself; https://kubernetes.default.svc.&lt;networking.clusterDomain&gt; by default, as in every kubeadm cluster. A change rolls the API server twice, and the issuer it replaces stays accepted for at least 366 days. |
| `discovery` | [ServiceAccountDiscovery](#serviceaccountdiscovery) | discovery Public makes the issuer the operator's discovery URL with this ControlPlane's UID as its last segment, &lt;discovery.url&gt;/&lt;metadata.uid&gt;, whose discovery document and key set the operator publishes to anyone. While the operator has no discovery URL, the API server keeps signing with the issuer it has, and APIServerReady says why (DiscoveryUnsupported). One of Public. |

### ServiceAccountDiscovery

ServiceAccountDiscovery is who serves a ControlPlane's ServiceAccount issuer discovery to the world: Public, the operator.

| Value | |
| --- | --- |
| `Public` |  |

### RestoreFrom

RestoreFrom names the Backup a new control plane starts from.
The ControlPlane serves the Backup's data from the start, but runs no controller manager, and its ComponentCredentials get no token, until it is released and no ControlPlane with the Backup's source UID exists in the namespace.

| Field | Type | |
| --- | --- | --- |
| `backupRef` **required** | [LocalReference](#localreference) | Names a Backup in the ControlPlane's namespace, never another tenant's. |
| `release` | [RestoreRelease](#restorerelease) | Pending until the owner has made sure nothing outside the cluster acts on the restored objects, then Released, for good. Default: `Pending`. One of Pending, Released. |

### LocalReference

LocalReference names an object in the same namespace.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | name of the object. |

### RestoreRelease

RestoreRelease says whether a restored control plane may run its controller manager and give its ComponentCredentials tokens.

| Value | |
| --- | --- |
| `Pending` | Keeps the controller manager stopped and the ComponentCredentials without a token. |
| `Released` | Lets both go once the Backup's source is gone. |

### ControlPlaneStatus

ControlPlaneStatus is what Lodia observed and did.

| Field | Type | |
| --- | --- | --- |
| `conditions` | list of [Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) | What the parts of the control plane report; Ready is True while the cluster can be used. |
| `observedGeneration` | integer | The newest generation every readiness condition has been reported for. |
| `target` | [Target](#target) | What Lodia rolls now. |
| `operatorRevision` | string | The one of target once every part of the control plane has run it whole; absent from the grant of another revision until then. |
| `kubernetes` | [KubernetesStatus](#kubernetesstatus) | The version every component runs and the upgrade in progress. |
| `rehearsal` | [RehearsalStatus](#rehearsalstatus) | The minor step the condition Rehearsed is about. |
| `components` | [ComponentsStatus](#componentsstatus) | The rollouts of the API server, the controller manager and the scheduler. |
| `serviceAccount` | [ServiceAccountStatus](#serviceaccountstatus) | The ServiceAccount issuers the API server accepts. |
| `addons` | [AddonsStatus](#addonsstatus) | What Lodia last applied in full inside the tenant, the endpoint the tenant is rendered for, and the CAs that the tenant's own copies follow. |
| `endpoint` | [EndpointStatus](#endpointstatus) | Where the control plane is reachable. |
| `certificatesNotAfter` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | The earliest expiry among the certificates that Lodia keeps in Secrets for this ControlPlane, its CAs among them. It counts each Secret's own certificate and the newest complete etcd generation, and leaves out the replaced certificates in the CA bundles, the link behind a certificate, a kubelet signer that does not sign yet, and a previous etcd generation. |
| `datastore` | [DatastoreStatus](#datastorestatus) | The store in use. |
| `snapshots` | [SnapshotLocation](#snapshotlocation) | Where this ControlPlane's continuous snapshots are. Lodia writes it from the Etcd while one exists, and from the target of a restore's copy before that copy starts, keeps it while no Etcd exists, and removes it during the deletion once the prefix is found empty or kept. |
| `restore` | [RestoreStatus](#restorestatus) | The restore this ControlPlane's data came from. Lodia writes it and keeps it for the ControlPlane's life, with or without a store. |
| `memberRestore` | [MemberRestoreStatus](#memberrestorestatus) | The last etcd member that came back from the store's snapshots or empty; Lodia restarts the API server, then the controller manager and the scheduler, once for each. The next one replaces it. |
| `encryption` | [EncryptionStatus](#encryptionstatus) | How far the API servers and the Secrets in etcd are with the file of encryption keys, Secret &lt;ControlPlane&gt;-encryption-config. |
| `nodes` | [NodesStatus](#nodesstatus) | nodes summarise the tenant's nodes. |
| `health` | [HealthStatus](#healthstatus) | Present while Lodia holds the controller manager. |
| `maintenance` | [MaintenanceStatus](#maintenancestatus) | The maintenance Lodia was asked for and did. |

### Target

Target is the state Lodia rolls towards now.

| Field | Type | |
| --- | --- | --- |
| `version` | string | The Kubernetes version the API server rolls to now: one minor at a time towards spec.version, and with maintenance.autoUpdate.kubernetesVersion the newest patch of that minor, moved in the window. |
| `operatorRevision` | string | The operator revision this tenant may be rendered with: the operator's build version and a digest of its rendering configuration, compared for equality only. |
| `datastoreClass` | [DatastoreClassGeneration](#datastoreclassgeneration) | The UID and generation of the DatastoreClass that status.datastore.classRef names which the Etcd may run: an edit of the class, or a class created again under its name, reaches the Etcd once it is granted, in the window. |
| `scheduleTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When a change Lodia initiates may roll: while it waits for the window, the window's next start; while it waits for a slot of the fleet, the time from which it has waited for nothing else, which orders the queue. |

### DatastoreClassGeneration

DatastoreClassGeneration is a generation of one DatastoreClass: a class deleted and created again under its name has another UID, and starts again at generation 1.

| Field | Type | |
| --- | --- | --- |
| `uid` **required** | string | uid of the class. |
| `generation` **required** | integer | The class's generation. At least 1. |

### KubernetesStatus

KubernetesStatus is the running version and the upgrade in progress.

| Field | Type | |
| --- | --- | --- |
| `version` | string | The oldest of the versions the components and the addons report, and absent until all of them do. |
| `upgrade` | [UpgradeStatus](#upgradestatus) | Present from the moment a version change starts, a patch moving the target or a minor step passing its preflight, until every component and the addons run target.version. It ends early when spec.version goes back to the target's minor before the step has moved the target. |

### UpgradeStatus

UpgradeStatus is the version change in progress.

| Field | Type | |
| --- | --- | --- |
| `step` **required** | [UpgradeStep](#upgradestep) | Rehearsal while a minor step is rehearsed on a copy of the API server, then Backup while its pre-upgrade Backup is taken, both before the target moves, then the first of the others not at the target yet. One of Rehearsal, Backup, APIServer, ControllerManager, Scheduler, Addons. |
| `startTime` **required** | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When the version change started. |

### UpgradeStep

UpgradeStep is a step of a version change, in their order: the rehearsal and the pre-upgrade Backup of a minor step, then the API server, the controller manager and the scheduler, and the objects inside the tenant.

| Value | |
| --- | --- |
| `Rehearsal` |  |
| `Backup` |  |
| `APIServer` |  |
| `ControllerManager` |  |
| `Scheduler` |  |
| `Addons` |  |

### RehearsalStatus

RehearsalStatus names the minor step a rehearsal ran for.

| Field | Type | |
| --- | --- | --- |
| `version` **required** | string | The Kubernetes version the step goes to. |

### ComponentsStatus

ComponentsStatus is the rollout of each control plane component.

| Field | Type | |
| --- | --- | --- |
| `apiServer` | [ComponentStatus](#componentstatus) | The rollout of the API server. |
| `controllerManager` | [ComponentStatus](#componentstatus) | The rollout of the controller manager. |
| `scheduler` | [ComponentStatus](#componentstatus) | The rollout of the scheduler. |

### ComponentStatus

ComponentStatus counts one component's replicas, those its Deployment asks for, and says what all of them run.

| Field | Type | |
| --- | --- | --- |
| `desiredReplicas` **required** | integer | How many the Deployment or the Etcd asks for. At least 0. |
| `readyReplicas` **required** | integer | readyReplicas never exceeds desiredReplicas. At least 0. |
| `updatedReplicas` | integer | updatedReplicas run the current spec and are available, where a Deployment's counts every replica of the current spec; absent until the controllers that roll them out have taken up the last change. At least 0. |
| `version` | string | The Kubernetes version that every replica of the component last ran. |
| `restartTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | The time of the last change of a Secret that every pod of the component has restarted for, which is the Secret's lodia.io/restart-time. No older pod is left then, not even one that terminates. It stays while no pod runs, and never goes back. |

### ServiceAccountStatus

ServiceAccountStatus is the ServiceAccount issuers the API server accepts.

| Field | Type | |
| --- | --- | --- |
| `issuers` | list of [ServiceAccountIssuer](#serviceaccountissuer) | The ServiceAccount issuers the API server accepts, the one it signs with first. One it no longer signs with stays for at least 366 days, and a change of issuer adds none past 10. Register &lt;discovery.url&gt;/&lt;metadata.uid&gt; with a cloud once it is listed, and remove it there once it leaves. |

### ServiceAccountIssuer

ServiceAccountIssuer is a ServiceAccount issuer the API server accepts.

| Field | Type | |
| --- | --- | --- |
| `url` **required** | string | The issuer, the iss claim of the tokens it signs. |
| `stoppedSigningTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When Lodia found that no replica of the API server signs with url any more; absent on the issuer that signs and on one a change brings in. |

### AddonsStatus

AddonsStatus is what Lodia last applied in full inside the tenant, the endpoint the granted operator revision has rendered the tenant for, and the CAs that the tenant's own copies follow.
It can exist before the addons were ever applied in full, and has no version then.

| Field | Type | |
| --- | --- | --- |
| `version` | string | The Kubernetes version of that render. |
| `operatorRevision` | string | The operator revision of that render. |
| `endpoint` | [EndpointStatus](#endpointstatus) | The status.endpoint that the objects inside the tenant name, cluster-info and kube-proxy's kubeconfig among them; after a move it follows status.endpoint once they are written. |
| `trustTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | The later lodia.io/restart-time of the two bundles that kube-system/extension-apiserver-authentication in the tenant holds, that of the client CAs in client-ca-file and that of the front proxy's CA in requestheader-client-ca-file. Extension API servers learn from it whose certificates to accept; a CredentialRotation of the client CA, the request CA or the internal CAs ends with it. |
| `clusterCATime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | The lodia.io/restart-time of the cluster CA bundle that the tenant has in cluster-info of kube-public, which kubeadm join reads, and in kube-root-ca.crt of kube-system; a CredentialRotation of the cluster CA ends with it. The controller manager writes the second into every namespace, where pods read it, and Lodia looks at that of kube-system alone. It reads the bundle only when it starts, so after a change the field follows once it has restarted. |
| `tunnelClient` | [TunnelClientStatus](#tunnelclientstatus) | The client certificate of the in-cluster tunnel that the nodes have, from Secret kube-system/apiserver-proxy-client in the tenant; absent without endpoint.gateway. In a CredentialRotation of the internal CAs the old tunnel CA leaves five minutes after the nodes have a certificate of the new one. |

### EndpointStatus

EndpointStatus is where the control plane is reachable from outside the management cluster and from the tenant's pods.
It is written whole once the API server's and konnectivity's public addresses exist; until then it is absent.

| Field | Type | |
| --- | --- | --- |
| `apiServer` **required** | [HostPort](#hostport) | The API server's public endpoint. |
| `konnectivity` **required** | [HostPort](#hostport) | Where konnectivity agents reach the konnectivity server. |
| `inCluster` **required** | [HostPort](#hostport) | Where the tenant's pods reach the API server: the endpoint of its kubernetes Service, which Lodia writes. |
| `tunnel` | [HostPort](#hostport) | Where apiserver-proxy reaches the API server for the tenant's pods; in gateway mode only. |

### HostPort

HostPort is a host and a port.

| Field | Type | |
| --- | --- | --- |
| `host` **required** | string | An IP address, an IPv6 one without brackets, or a lowercase DNS name: labels of at most 63 characters, and not digits and dots alone. |
| `port` **required** | integer | A TCP port. At least 1. At most 65535. |

### TunnelClientStatus

TunnelClientStatus names a client certificate of the in-cluster tunnel, and says since when the nodes have it.

| Field | Type | |
| --- | --- | --- |
| `hash` **required** | string | The SHA-256 of tls.crt of Secret &lt;cp&gt;-tunnel-client, in hexadecimal. |
| `since` **required** | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When Lodia found the certificate in the tenant's Secret for the first time. |

### DatastoreStatus

DatastoreStatus is the store the API server uses. Lodia writes it whole once the store exists.

| Field | Type | |
| --- | --- | --- |
| `classRef` | [DatastoreClassStatus](#datastoreclassstatus) | The DatastoreClass that every member of a dedicated etcd last ran; a first class, and one of another name, is there as soon as the Etcd names it. |
| `desiredReplicas` **required** | integer | How many the Deployment or the Etcd asks for. At least 0. |
| `readyReplicas` **required** | integer | readyReplicas never exceeds desiredReplicas. At least 0. |
| `updatedReplicas` | integer | updatedReplicas run the current spec and are available, where a Deployment's counts every replica of the current spec; absent until the controllers that roll them out have taken up the last change. At least 0. |

### DatastoreClassStatus

DatastoreClassStatus is a DatastoreClass at the generation that every member of etcd last ran.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | The DatastoreClass's name. |
| `uid` **required** | string | uid of the class. |
| `generation` **required** | integer | The class's generation. At least 1. |

### SnapshotLocation

SnapshotLocation is where snapshots are: a store, a bucket in it and a prefix in the bucket.

| Field | Type | |
| --- | --- | --- |
| `provider` **required** | [StoreProvider](#storeprovider) | The object store's kind. One of S3, GCS, ABS, Swift. |
| `endpoint` | string | endpoint of an S3-compatible store; absent for the provider's own. |
| `bucket` **required** | string | The bucket in the store. |
| `prefix` **required** | string | The prefix in the bucket. |
| `datastoreClassName` | string | The DatastoreClass whose store and credentials the snapshots were written with, as the Etcd records it. |

### StoreProvider

StoreProvider is the kind of an object store: S3, GCS, ABS or Swift.

### RestoreStatus

RestoreStatus is a completed restore from a Backup: Lodia writes it once the restored data is cleaned up and a full snapshot of it is in the store.

| Field | Type | |
| --- | --- | --- |
| `backupRef` **required** | [UIDReference](#uidreference) | The Backup restored. |
| `sourceRef` **required** | [UIDReference](#uidreference) | The ControlPlane the Backup was taken of, which this one replaces: while one with its UID exists in the namespace, the controller manager does not run and no ComponentCredential gets a token. |
| `completionTime` **required** | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When the restored data was cleaned up and snapshotted. |

### UIDReference

UIDReference names an object in the same namespace by its name and the one object that had that name, since a name can be taken again and a UID never; the object may be gone.
A field that holds one is named fooRef, as the API conventions name a reference to another object.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | name of the object. |
| `uid` **required** | string | uid of the object. |

### MemberRestoreStatus

MemberRestoreStatus is a member of the dedicated etcd that came back with a new data life: restored by etcd-backup-restore from the store's snapshots, at the revision of the last snapshot, or started empty.

| Field | Type | |
| --- | --- | --- |
| `member` **required** | string | The member's name. |
| `detectionTime` **required** | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When an operator replica found the new data life, up to about two minutes after it began, or one second after the detectionTime of the record it replaced when that is not earlier. |
| `from` **required** | [MemberRestoreFrom](#memberrestorefrom) | Snapshots for a member restored from the store's snapshots, which lost the writes after the last snapshot, and Empty for one that started empty, which lost every write. One of Snapshots, Empty. |
| `completionTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When Lodia found the API server, the controller manager and the scheduler restarted for it, every replica of theirs; until then DatastoreReady says MemberRestored. |

### MemberRestoreFrom

MemberRestoreFrom is what a member's new data life came from.

| Value | |
| --- | --- |
| `Snapshots` | Is a member restored from the store's snapshots: the writes etcd acknowledged after the last snapshot are lost. |
| `Empty` | Is a member that started empty: every write is lost. |

### EncryptionStatus

EncryptionStatus is what Lodia found of the file of encryption keys on the API servers, and of the keys in etcd, at which it looks once a day.

| Field | Type | |
| --- | --- | --- |
| `complete` | string | The resourceVersion of Secret &lt;ControlPlane&gt;-encryption-config whose file lacks no key that a Secret in etcd needs; a Backup copies the keys of no other version. |
| `loaded` | string | The resourceVersion of that Secret whose complete file every API server has loaded. |
| `rewritten` | string | The resourceVersion of that Secret at which every Secret in etcd is on the first key of the file, the one that writes. |
| `missingKey` | string | The name of a key that a Secret in etcd needs and the file lacks, or identity where the Secret is not encrypted; CertificatesReady is False until the newest copy of the file is back. |
| `waitsFor` | string | What a rotation or a change of the provider waits for: a pod of the API server that has not loaded the file, a Secret that cannot be written again, an API server that writes slowly, a turn behind other ControlPlanes, or room in etcd. |

### NodesStatus

NodesStatus summarises the tenant's nodes.

| Field | Type | |
| --- | --- | --- |
| `total` **required** | integer | How many there are. At least 0. |
| `ready` **required** | integer | ready never exceeds total. At least 0. |
| `outdatedKubelets` | integer | outdatedKubelets run an older minor than the control plane. |
| `oldestKubeletVersion` | string | The oldest version a node's kubelet reports. |
| `truncated` | boolean | True when Lodia stopped listing the Nodes at a bound: total and ready count what it read, and outdatedKubelets and oldestKubeletVersion are absent. |

### HealthStatus

HealthStatus reports the controller manager hold.

| Field | Type | |
| --- | --- | --- |
| `controllerManagerHold` | [ControllerManagerHold](#controllermanagerhold) | Present while the hold lasts. |

### ControllerManagerHold

ControllerManagerHold is one hold of the controller manager's leader lease.

| Field | Type | |
| --- | --- | --- |
| `acquireTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | The Lease's acquireTime. |
| `silentNodes` | integer | How many of the counted nodes are silent. |
| `countedNodes` | integer | How many nodes the hold counts. |

### MaintenanceStatus

MaintenanceStatus is the maintenance Lodia was asked for and did.

| Field | Type | |
| --- | --- | --- |
| `lastHandled` | string | The value of the annotation lodia.io/maintain-requested-at that Lodia acted on last; a value longer than this field holds is not handled. |
| `settlingStartTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When Lodia first found the change it started in the tenant's slot of the fleet no longer rolling; the slot is kept for a settling time after it. |
| `slotAcquireTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When the change Lodia started took a slot of the fleet: the tenant holds the slot while this is present, until the change settles or the ControlPlane is deleted. |

## DatastoreClass

DatastoreClass is how a dedicated etcd is built.
The class annotated lodia.io/is-default-class: "true" serves ControlPlanes that name none.
An edit of etcd, backup or placement restarts the etcd of every ControlPlane on the class, each in its maintenance window.
A new secretRef and a new region reach them at once and restart nothing.
An edit of the Secret itself can go unnoticed for an hour.

| Field | Type | |
| --- | --- | --- |
| `spec` **required** | [DatastoreClassSpec](#datastoreclassspec) | How the etcd is built. |

### DatastoreClassSpec

DatastoreClassSpec describes a dedicated etcd. Members follow the ControlPlane: one, or three with high availability.

| Field | Type | |
| --- | --- | --- |
| `etcd` | [EtcdSettings](#etcdsettings) | Configures the members. |
| `storage` **required** | [EtcdStorage](#etcdstorage) | The members' volumes. |
| `backup` | [EtcdBackup](#etcdbackup) | Where and how often snapshots go; without it, no backups. |
| `placement` | [Placement](#placement) | Says where members run. |

### EtcdSettings

EtcdSettings configure etcd members.

| Field | Type | |
| --- | --- | --- |
| `quotaBackendBytes` | [Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#quantity-resource-core) | The database size past which etcd takes no writes but deletes until space is freed. An existing etcd takes a larger one only up to half of its volume, which never grows. Default: `4Gi`. |
| `autoCompactionMode` | string | Etcd's own compaction's mode, periodic or revision. Default: `periodic`. One of periodic, revision. |
| `autoCompactionRetention` | string | A number of hours or a duration in periodic mode, a revision count in revision mode; etcd refuses to start with anything else. Default: `15m`. |
| `defragmentationSchedule` | [CronSchedule](#cronschedule) | A cron expression of five fields separated by single spaces, without lists, whose ranges ascend and whose days of the week run from 1 to 6, since etcd-druid refuses 0 and the backup sidecar 7; */7 selects Sunday. Defragmentation runs followers first, the leader last. Without a schedule it runs at midnight UTC every third day. |
| `resources` | [Resources](#resources) | resources of each member's etcd, merged by name over the operator's defaults.resources.etcd. |
| `sidecarResources` | [Resources](#resources) | sidecarResources of each member's backup-restore sidecar, which runs in every member, a class without a store included, merged by name over the operator's defaults.resources.etcd-backup-restore. |

### CronSchedule

CronSchedule is a cron expression both etcd-druid and the backup sidecar accept.

### EtcdStorage

EtcdStorage is the members' persistent volumes.

| Field | Type | |
| --- | --- | --- |
| `storageClassName` | string | The StorageClass; absent means the cluster's default. A change reaches only an etcd created after it. |
| `size` **required** | [Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#quantity-resource-core) | size of each member's volume. A change reaches only an etcd created after it: the volumes of a running one never grow. |
| `reclaimPolicy` | string | What happens to the volumes and the continuous snapshots of a deleted ControlPlane: Delete deletes both, the snapshots on S3-compatible stores alone; Retain keeps both, and so does a class that is gone. Default: `Retain`. One of Delete, Retain. |

### EtcdBackup

EtcdBackup is continuous snapshots to object storage.

| Field | Type | |
| --- | --- | --- |
| `store` **required** | [BackupStore](#backupstore) | The bucket. |
| `fullSnapshotSchedule` | [CronSchedule](#cronschedule) | A cron expression as etcd.defragmentationSchedule takes it, of a day that comes. Default: `0 0 * * *`. |
| `deltaSnapshotPeriodSeconds` | integer | How often a delta snapshot is taken: a member restored from the store loses the writes after the last one. 0 takes none, so it loses all since the last full snapshot. Default: `300`. At least 0. |
| `retention` | [BackupRetention](#backupretention) | How many full snapshots are kept; without it the newest 7, etcd-druid's default. |

### BackupStore

BackupStore is an object storage bucket.

| Field | Type | |
| --- | --- | --- |
| `provider` **required** | [StoreProvider](#storeprovider) | The object store's kind. One of S3, GCS, ABS, Swift. |
| `bucket` **required** | string | bucket name. |
| `prefix` | string | prefix inside the bucket; each ControlPlane's snapshots go under &lt;prefix&gt;/&lt;namespace UID&gt;/controlplanes/&lt;ControlPlane UID&gt;. |
| `region` | string | region of the bucket. An S3 store needs one, here or under the key region of the credentials Secret: the backup sidecar does not start without it. |
| `endpoint` | string | endpoint for S3-compatible stores. |
| `secretRef` **required** | [SecretReference](#secretreference) | Names the Secret with the credentials, under etcd-backup-restore's keys: for S3 accessKeyID and secretAccessKey, and for most other S3-compatible stores s3ForcePathStyle: "true". Lodia copies it into each tenant's namespace. |

### SecretReference

SecretReference names a Secret in a namespace.

| Field | Type | |
| --- | --- | --- |
| `name` **required** | string | name of the Secret. |
| `namespace` **required** | string | namespace of the Secret. |

### BackupRetention

BackupRetention is how many snapshots are kept.

| Field | Type | |
| --- | --- | --- |
| `fullSnapshots` | integer | How many full snapshots a running ControlPlane keeps, the newest. Each Backup takes one too, and so do the recovery of a full etcd and a roll that changes an image or the number of members. So they span fewer days than the schedule. Only the newest keeps the delta snapshots after it: an older one restores to its own revision. Default: `30`. At least 1. At most 3650. |

## KubeconfigRequest

KubeconfigRequest asks for a short-lived kubeconfig in a user's name for the request's public key, whoever made it.
Lodia answers in status and deletes the request at its deadline.

| Field | Type | |
| --- | --- | --- |
| `spec` **required** | [KubeconfigRequestSpec](#kubeconfigrequestspec) | What the requester asks for. |
| `status` | [KubeconfigRequestStatus](#kubeconfigrequeststatus) | Lodia's answer. |

### KubeconfigRequestSpec

KubeconfigRequestSpec is whose access to which ControlPlane is asked for, with which key, and for how long.

| Field | Type | |
| --- | --- | --- |
| `controlPlaneRef` **required** | [LocalReference](#localreference) | Names a ControlPlane in this namespace. |
| `username` **required** | string | The requester's own username, or any user's for a requester that may create controlplanes/userkubeconfig for the ControlPlane, as the admission policy kubeconfigrequests.lodia.io requires; the certificate's user is lodia:viewer:&lt;username&gt; with access View and lodia:user:&lt;username&gt; otherwise. |
| `access` | [KubeconfigAccess](#kubeconfigaccess) | What the kubeconfig may do: ClusterAdmin everything, View read most objects but no Secrets, and without it what the tenant's own RBAC gives the user lodia:user:&lt;username&gt;. One of ClusterAdmin, View. |
| `request` **required** | string, in base64 | A PEM PKCS#10 certificate request, in base64 in a manifest, of which Lodia uses the public key only: RSA of 2048 to 8192 bits, ECDSA P-256, P-384 or P-521, or Ed25519. |
| `expirationSeconds` | integer | Counts from the request's creation. Nothing ends one certificate sooner, deleting the request included: a CredentialRotation of KubeconfigRequestCA with gracePeriodSeconds 0 ends them all. Default: `3600`. At least 600. At most 86400. |

### KubeconfigAccess

KubeconfigAccess is what a KubeconfigRequest's certificate carries beyond the user lodia:user:&lt;username&gt;: ClusterAdmin the group lodia:cluster-admins, for which the admission policy requires create on controlplanes/adminkubeconfig for the ControlPlane, and View the group lodia:viewers, with the user lodia:viewer:&lt;username&gt; instead, for which it requires create on controlplanes/viewerkubeconfig; neither permission admits the other level.

| Value | |
| --- | --- |
| `ClusterAdmin` | Puts the certificate in lodia:cluster-admins. |
| `View` | Puts the certificate in lodia:viewers. |

### KubeconfigRequestStatus

KubeconfigRequestStatus is the issued kubeconfig.

| Field | Type | |
| --- | --- | --- |
| `conditions` | list of [Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) | conditions include Ready. |
| `kubeconfig` | string, in base64 | Names the public endpoint and the cluster CA bundle and embeds the certificate, in base64 in a manifest. It has no key: whoever holds the key of the request adds it. |
| `expirationTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | The certificate's NotAfter. |

## ComponentCredential

ComponentCredential gives a component that runs beside a ControlPlane, such as Cluster API or a cloud controller, a ServiceAccount of its own in the tenant, kube-system/lodia-&lt;component&gt;.
Its name is &lt;ControlPlane&gt;.&lt;component&gt;.
Lodia keeps a token of the ServiceAccount in the Secret &lt;name&gt;.kubeconfig, controlled by the ControlPlane.
It asks for seven days and replaces the token each day, or at half its life where the API server's service-account-max-token-expiration grants less than two days.
Deleting the object deletes the ServiceAccount, which ends its tokens.
A ControlPlane with spec.restoreFrom gets no token until its restore is complete, it is released and no ControlPlane with the Backup's source UID exists in the namespace.

| Field | Type | |
| --- | --- | --- |
| `spec` | [ComponentCredentialSpec](#componentcredentialspec) | What the component may do in the tenant. |
| `status` | [ComponentCredentialStatus](#componentcredentialstatus) | Says whether the Secret holds a token that works. |

### ComponentCredentialSpec

ComponentCredentialSpec is what the component may do in the tenant.

| Field | Type | |
| --- | --- | --- |
| `access` | [ComponentAccess](#componentaccess) | What Lodia binds to the ServiceAccount: ClusterAdmin binds cluster-admin through the ClusterRoleBinding lodia:component:&lt;component&gt;. Without it Lodia binds nothing and deletes a binding of that name, and the tenant's own RBAC decides. Lowering it ends no request a token has open, such as a watch. One of ClusterAdmin. |

### ComponentAccess

ComponentAccess is what Lodia binds to a component's ServiceAccount in the tenant.

| Value | |
| --- | --- |
| `ClusterAdmin` | Binds the ServiceAccount to cluster-admin. |

### ComponentCredentialStatus

ComponentCredentialStatus says whether the Secret holds a token that works.

| Field | Type | |
| --- | --- | --- |
| `conditions` | list of [Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) | conditions include Ready. |

## Backup

Backup is a sealed copy of a ControlPlane's etcd in the DatastoreClass's store, from which a new ControlPlane can start, and replace its source.
A Job restores the copy, finds the seal in it, and runs the restore's cleanup on it.
A Backup without that answer may be Ready all the same, and then says why it was not rehearsed. It outlives its source.
The copy is restored only through this object, and goes with it from an S3-compatible store.

| Field | Type | |
| --- | --- | --- |
| `spec` **required** | [BackupSpec](#backupspec) | Names the ControlPlane to snapshot. |
| `status` | [BackupStatus](#backupstatus) | The copy's progress and where it is. |

### BackupSpec

BackupSpec names the ControlPlane to snapshot.

| Field | Type | |
| --- | --- | --- |
| `controlPlaneRef` **required** | [LocalReference](#localreference) | Names a ControlPlane in this namespace. |

### BackupStatus

BackupStatus is the copy's progress, what it was taken of, and where it is.

| Field | Type | |
| --- | --- | --- |
| `conditions` | list of [Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) | conditions include Ready. |
| `sourceRef` | [UIDReference](#uidreference) | The ControlPlane the Backup was taken of. |
| `kubernetesVersion` | string | The version of the source's API servers, which alone write its etcd, when the Backup started: its status.components.apiServer.version, or its status.target.version while there is none. A ControlPlane restored from the Backup runs the same minor. |
| `networking` | [Networking](#networking) | The source's networking, which a ControlPlane restored from the Backup must have too. |
| `snapshots` | [BackupSnapshotLocation](#backupsnapshotlocation) | Where the copy is: the store it was sealed in and the Backup's own prefix there. |
| `quotaBackendBytes` | [Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#quantity-resource-core) | The source etcd's quota when the Backup started, the one bound Lodia has on the size of the copy: a ControlPlane restored from the Backup needs at least this quota. |
| `startTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When the Backup started. |
| `completionTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When the Backup was complete. |

### BackupSnapshotLocation

BackupSnapshotLocation is where a Backup's copy is.

| Field | Type | |
| --- | --- | --- |
| `provider` **required** | [StoreProvider](#storeprovider) | The object store's kind. One of S3, GCS, ABS, Swift. |
| `endpoint` | string | endpoint of an S3-compatible store; absent for the provider's own. |
| `bucket` **required** | string | The bucket in the store. |
| `prefix` **required** | string | The prefix in the bucket. |
| `datastoreClassName` | string | The DatastoreClass whose store and credentials the snapshots were written with, as the Etcd records it. |
| `fromSecret` | [StoreSecretFields](#storesecretfields) | The part of the store that the provider reads from the credentials Secret. |

### StoreSecretFields

StoreSecretFields are the keys of a store's credentials Secret that name the store rather than authenticate to it, as etcd-backup-restore reads them; an absent key stays unset.
Each is one provider's.

| Field | Type | |
| --- | --- | --- |
| `endpoint` | string | S3's deprecated endpoint key. |
| `region` | string | S3's, which picks the partition, and with it the bucket of that name. |
| `storageAPIEndpoint` | string | GCS's deprecated endpoint key. |
| `storageAccount` | string | The ABS account. |
| `domain` | string | ABS's deprecated domain key. |
| `authURL` | string | Swift's Keystone, whose catalog names the store. |
| `tenantName` | string | The Swift project, whose account holds the containers. |
| `domainName` | string | The Keystone domain of the Swift project. |

## CredentialRotation

CredentialRotation asks for one credential of a ControlPlane to be replaced, and records how the replacement stands.
Lodia keeps what was asked in its own Secrets, so a replacement that has started runs to its end whatever becomes of the object.

| Field | Type | |
| --- | --- | --- |
| `spec` **required** | [CredentialRotationSpec](#credentialrotationspec) | The credential to replace, who asked, and how long the old one stays trusted. |
| `status` | [CredentialRotationStatus](#credentialrotationstatus) | Where the rotation stands. |

### CredentialRotationSpec

CredentialRotationSpec is which credential of which ControlPlane is replaced, who asked, and how long the old credential stays trusted.
After creation gracePeriodSeconds can only be lowered and ifLost only become Replace; the whole spec stays as it is once Ready is True or its reason is Completing, ControlPlaneNotFound, PolicyNotEnforced or RecordLost.

| Field | Type | |
| --- | --- | --- |
| `controlPlaneRef` **required** | [LocalReference](#localreference) | Names a ControlPlane in this namespace. |
| `credential` **required** | [RotationCredential](#rotationcredential) | The credential to replace: ClusterCA, which cuts nobody off while its key is there, and whose old certificate every node and every kubeconfig goes on trusting until it is replaced; InternalCAs, which restarts etcd and the API servers and asks nothing of a node or a kubeconfig; ClientCA, which ends every copy of the kubeconfigs of Lodia and of the control plane's components and touches the nodes as kubeletCertificates says; KubeconfigRequestCA, which ends every kubeconfig of a KubeconfigRequest and nothing else; ServiceAccountKey, which ends every token of a ServiceAccount that the old key signed; or EncryptionKey, which has every Secret in etcd written again with a new key, while the old one stays in its file, for reading only. One of ClusterCA, InternalCAs, ClientCA, KubeconfigRequestCA, ServiceAccountKey, EncryptionKey. |
| `requestedBy` **required** | string | The username of whoever asks for the rotation, which the admission policy credentialrotations.lodia.io requires to be the requester's own, who must also be allowed to create controlplanes/credentialrotation for the ControlPlane. |
| `gracePeriodSeconds` | integer | How long the old credential stays trusted: with KubeconfigRequestCA from the rotation's start, with ClientCA from when the controller manager signs with the new kubelet signer, and with ServiceAccountKey from when the new key signs. Left out it is 25 hours, within which the last kubeconfig of the old request CA has expired, so that a longer one changes nothing there. With ClusterCA it is set only beside ifLost Replace, and counts only where the key of the old CA is lost: nodes that joined before the grace, and kubeconfigs from before it, are cut off at its end, and left out it is 30 days. With InternalCAs, and with ClientCA unless kubeletCertificates is Revoke, it is refused, since nothing waits for it. After a leak of the client CA or of the request CA set 0, or whoever has the old credential goes on using it until the grace is over. With ServiceAccountKey every kubelet has renewed the tokens of its pods within 25 hours, while a 0 refuses every pod until its kubelet does, which takes up to an hour, and a day for a token made for longer. With EncryptionKey it is how long the new key is there before it writes, so that a nightly copy of Secret &lt;ControlPlane&gt;-encryption-config has it first. It begins anew after CertificatesReady was False for more than a minute, since nothing is copied then. A 0 waits for no copy, so make one as soon as this object says so. It may only be lowered, which hurries the rotation, and while this object waits for another rotation, that one too; one of the cluster CA takes only a 0, and only once its own object is gone. At least 0. At most 2592000. |
| `kubeletCertificates` | [KubeletCertificates](#kubeletcertificates) | What becomes of the nodes: Keep, also when absent, and they go on working; or Revoke, and every node that still shows a certificate of an old signer is refused until it joins again. With Revoke set the ControlPlane's spec.health.holdControllerManager to false first, since the controller manager signs their new certificates. If a kubelet signer or a node's certificate leaked, set gracePeriodSeconds to 0 and turn the approval of kubelet certificates off too, the controller manager's or the platform's own: while both CAs are trusted, a node with an old certificate would get one of the new signer. Turn it back on only once the rotation is Completed and the requests to kubernetes.io/kube-apiserver-client-kubelet filed meanwhile are deleted. Otherwise leave the approval on, since the nodes that join again need it. It is set only with ClientCA, at creation or never. One of Keep, Revoke. |
| `ifLost` | [IfLost](#iflost) | What becomes of a credential whose Secret is lost: Wait, also when absent, and the rotation waits until a copy is put back; or Replace, and Lodia makes a new one without it. Set Replace only if no copy will come: a new cluster CA cuts off every node and every kubeconfig that is not replaced within gracePeriodSeconds, and a new ServiceAccount key refuses every token of the old one at once. If &lt;ControlPlane&gt;-client-ca and &lt;ControlPlane&gt;-kubelet-signer are both lost, put the first back: without it a new client CA needs kubeletCertificates Revoke and gracePeriodSeconds 0 in the same object, and cuts off every node at once. While the Secret is there it changes nothing. It can become Replace while the object waits, and never Wait again. It is set only with ClusterCA, InternalCAs, ClientCA and ServiceAccountKey: Lodia replaces a lost request CA by itself, and a lost encryption key never. One of Wait, Replace. |

### RotationCredential

RotationCredential is the credential a CredentialRotation replaces: ClusterCA is the CA that signs what the API server, konnectivity-server and the tunnel serve with, and what the API server shows to kubelets, so every node and every kubeconfig trusts it; InternalCAs are the CAs of etcd, of what the API server shows to extension API servers, and behind a Gateway of what the nodes show to the tunnel, which only the control plane and those servers trust; ClientCA is the CA that signs the certificates that Lodia and the control plane's components sign in with, and the kubelet signer; KubeconfigRequestCA is the CA that signs the certificates of KubeconfigRequests and nothing else; ServiceAccountKey is the key that signs the tokens of the tenant's ServiceAccounts; EncryptionKey is the key that encrypts the tenant's Secrets in etcd.

| Value | |
| --- | --- |
| `ClusterCA` | Is the tenant's cluster CA. |
| `InternalCAs` | Is the tenant's etcd CA, front-proxy CA and tunnel CA. |
| `ClientCA` | Is the tenant's client CA. |
| `KubeconfigRequestCA` | Is the tenant's request CA, which signs KubeconfigRequest certificates. |
| `ServiceAccountKey` | Is the key that signs the tokens of the tenant's ServiceAccounts. |
| `EncryptionKey` | Is the key that encrypts the tenant's Secrets in etcd. |

### KubeletCertificates

KubeletCertificates says whether the kubelet signers of the old client CA are kept past it, certified again by the new one, or leave with it.

| Value | |
| --- | --- |
| `Keep` | Certifies each old kubelet signer again. |
| `Revoke` | Lets the old kubelet signers leave with the old client CA. |

### IfLost

IfLost says whether a credential whose Secret is lost is waited for or replaced.

| Value | |
| --- | --- |
| `Wait` | Waits until a copy of the lost Secret is put back. |
| `Replace` | Makes a new credential without the lost Secret. |

### CredentialRotationStatus

CredentialRotationStatus is where the rotation stands.

| Field | Type | |
| --- | --- | --- |
| `conditions` | list of [Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) | conditions include Ready. |
| `graceEndTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When the grace of the old credential ends, once its beginning is known. The old credential leaves after it, but no sooner than all that Lodia runs uses the new one. A new encryption key writes from then on, and the old one stays for reading. |
| `completionTime` | [Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta) | When Lodia found that nothing trusts the old credential any more, but for what the message of Ready names. |
