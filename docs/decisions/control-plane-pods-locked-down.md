# A control plane's pods are locked down

Decided 2026-12-02.
Built; `internal/controller/workloads` holds the contexts of the pods Workloads renders, and etcd-druid's pods wait on [`todo.md`](../../todo.md); `internal/egress` builds every control plane pod's egress.

## Decision

- **Every container of a pod Workloads renders runs under Pod Security's `restricted` profile**: the API server's, the controller manager's and the scheduler's Deployments and the rehearsal's copy, init containers and native sidecars included.
  One helper, `restricted` in `internal/controller/workloads/render.go`, sets the pod's and every container's context:
  - the pod: user and group 65532, `runAsNonRoot`, `seccompProfile: RuntimeDefault`, which at pod level also covers an ephemeral container, which Pod Security checks again when one is added ([visitor.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/pod-security-admission/policy/visitor.go#L27-L37), [admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/pod-security-admission/admission/admission.go#L650-L661)), as kubeadm puts it in every static pod ([utils.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/util/staticpod/utils.go#L84-L89));
  - every container, since these fields exist only per container ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/api/core/v1/types.go#L5104-L5222)): `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `readOnlyRootFilesystem: true`;
  - kube-apiserver's container adds `NET_BIND_SERVICE` back: its binary carries that file capability, and without it in the bounding set the kernel refuses the exec ([commoncap.c](https://github.com/torvalds/linux/blob/v7.3/security/commoncap.c#L620-L657)), as kubeadm's rootless mode and Kamaji's restricted guide add it ([utils_linux.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/util/staticpod/utils_linux.go#L108-L117), [pod-security-restricted.md](https://github.com/clastix/kamaji/blob/26.11.6-edge/docs/content/guides/pod-security-restricted.md?plain=1#L72-L80)).
- **No container writes its root filesystem, and no `emptyDir` is added for one**: the signer's and konnectivity's socket volumes and the copy's `rehearsal` volume are all a pod writes.
  The controller manager logs once per start that it cannot create its FlexVolume directory and goes on ([plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/volume/plugins.go#L583-L587)), as it does as 65532 on a writable root.
- **The schema refuses the flags that would write to a read-only root** ([the reference](../api/controlplane.md#spec)): `cert-dir` for the controller manager and the scheduler, without which each keeps its self-signed serving certificate in memory ([serving.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/options/serving.go#L375-L412)); `enable-hostpath-provisioner` for the controller manager, whose provisioner creates each volume's directory under `/tmp` in its own container ([host_path.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/volume/hostpath/host_path.go#L298)); and `debug-socket-path` for kube-apiserver, since the only writable paths are Lodia's own mounts and the runtime's `/dev/shm` ([container_create.go](https://github.com/containerd/containerd/blob/v2.4.2/internal/cri/server/container_create.go#L1151-L1163)), and on Lodia's mounts the debug socket removes what sits at its path and listens there ([debugsocket.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/routes/debugsocket.go#L75-L83)), which would take the signer's or konnectivity-server's socket.
- **etcd-druid's pods, the members and its compaction and copy Jobs, keep etcd-druid's contexts**: etcd-druid v0.39.2 gives them no `drop: [ALL]` and no seccomp profile, the compaction Job no `runAsNonRoot` either, and the `Etcd` has no field for them, so Lodia mutates no other controller's pods and the gap waits on etcd-druid in `todo.md`.
- **Every pod of a control plane has an egress policy that names what it dials**, in the one policy of the controller that writes its ingress: a policy with the `Egress` type isolates every pod it selects ([network policies](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/services-networking/network-policies.md?plain=1#L60-L77)), so a second writer's would cut them to its own rules wherever the first has no egress yet, on a tenant held until its window or under a refusal:

  | policy | writer | selects | egress |
  |---|---|---|---|
  | `<cp>-kube-apiserver` | Workloads | the API server's pods | the DNS ports; the API server's pods on 6443; the etcd members on 2379; public networks; `network.apiServerEgress` |
  | `<cp>-kube-controller-manager`, `<cp>-kube-scheduler` | Workloads | their pods | the DNS ports; the API server's pods on 6443 |
  | `<cp>-rehearsal` | Workloads' `rehearsal` reconciler | the copy | the DNS ports; the etcd members on 2379; public networks; `network.apiServerEgress` |
  | `<cp>-etcd` | the Datastore controller | the members | the members on 2379, 2380 and, with a store, 8080; the DNS ports; the management API's ports; public networks; `network.storeEgress` |
  | `<cp>-etcd-compaction` | the Datastore controller | the compaction Job's pods | the DNS ports; the management API's ports; public networks; `network.storeEgress` |
  | `<cp>-etcd-copy` | the Datastore controller | the copy Job's pods | the DNS ports; public networks; `network.storeEgress` |

- **A destination with no address Lodia can know is named by port alone**: the cluster's DNS, `network.dnsPorts`, UDP and TCP, and the management API server, `network.managementAPIPorts`, by default 443 and 6443, which etcd's sidecar and the compaction Job call for their Leases.
  On Cilium with its defaults no CIDR rule reaches an API server on a node, not even `0.0.0.0/0`, while a rule with ports and no peer does ([network_policy.go](https://github.com/cilium/cilium/blob/v1.20.5/pkg/k8s/network_policy.go#L214-L224), [layer3.rst](https://github.com/cilium/cilium/blob/v1.20.5/Documentation/security/policy/layer3.rst?plain=1#L394-L407)), and 443 is the `kubernetes` Service's port, fixed by kube-apiserver, for an engine that checks before kube-proxy's rewrite ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-apiserver/app/server.go#L253)).
- **A pod of the control plane is named by its pods' labels**: the API Service's selector for the API server's pods, and the etcd client Service's selector, which `internal/etcddruid` gives Workloads ([clientservice.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/component/clientservice/clientservice.go#L117)), for the members.
  An engine that checks after the rewrite matches the pod, and the AWS network policy controller adds the cluster IP of every Service whose selector the policy's pod selector matches ([endpoints.go](https://github.com/aws/amazon-network-policy-controller-k8s/blob/v1.1.12/pkg/resolvers/endpoints.go#L571-L603)).
- **Public networks are a set of prefixes with no `/0` and no `except`**: every address but `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10`, link-local `169.254.0.0/16`, which holds every cloud's metadata address, `fc00::/7`, `fe80::/10`, the images of those IPv4 ranges under the NAT64 prefix `64:ff9b::/96` ([RFC 6052](https://www.rfc-editor.org/rfc/rfc6052#section-2.1)), and `network.blockedCIDRs` with the NAT64 images of its IPv4 ranges, built by `go4.org/netipx` as 47 IPv4 and 150 IPv6 blocks by default, one `ipBlock` each in one rule.
  The ranges are Gardener's for its seeds plus link-local ([peers.go](https://github.com/gardener/gardener/blob/v1.155.2/pkg/controller/networkpolicy/peers.go#L14-L35)).
  A platform whose own networks are not private, or that runs a network-specific NAT64 prefix, lists them, and their images under it, in `network.blockedCIDRs`; one that covers a family whole takes that family out, and with neither family left no rule is written, since a rule with no peer admits every destination.
- **The configuration's `network` section holds the rest**: `apiServerEgress` for a URL webhook or an issuer on a private address or served by the management cluster, and `storeEgress` for a store inside the management cluster or on a private network, both as NetworkPolicy egress rules so that a store in the cluster is named by selectors.
  `LoadConfig` refuses an `ipBlock` of `/0`, any `except` and a rule with no peer unless each of its ports names a port, which would admit every address, in either, since they land in Lodia's policies.
  At start, before its controllers, the operator sends one NetworkPolicy with every rule of the section to its own namespace by server-side dry run and refuses to start on a refusal, so that the management API server judges every value as it would in a tenant's policy; a webhook that cannot take a dry run gives no verdict, and the operator logs its name and starts.
  The section is in the operator revision's digest, so an edit reaches each tenant in its window ([upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md)).

## Why

- A tenant drives its API server: a URL webhook, an issuer, a request that panics a handler.
  As root, with containerd's default capabilities and a writable root, a flaw in it reaches the node with more than the process needs; as 65532 with nothing it writes but its sockets, it reaches what the restricted profile leaves to every pod.
- One user for every container keeps the signer's socket at 0600 and konnectivity's at 0770 to one owner that kube-apiserver reaches as itself.
- A tenant makes its API server dial where it names: a URL webhook, a JWT issuer at a private address, the cloud's metadata service, the management API server; without the `Egress` type every one of them is reachable.
- The AWS network policy agent before [#767](https://github.com/aws/aws-network-policy-agent/pull/767) writes each `except` as a deny of every port, over the pod's rules by port, DNS's included ([fw_rule_processor.go](https://github.com/aws/aws-network-policy-agent/blob/v1.5.0/pkg/fwruleprocessor/fw_rule_processor.go#L144-L158), [aws/aws-network-policy-agent#743](https://github.com/aws/aws-network-policy-agent/issues/743)), and Cilium 1.17 and 1.18 in single-stack mode, its default, turn a `/0` of either family into the `reserved:world` label every CIDR identity carries, so `::/0` with excepts admits every IPv4 address ([cidr.go](https://github.com/cilium/cilium/blob/v1.18.17/pkg/policy/api/cidr.go#L179-L182), [labels/cidr.go](https://github.com/cilium/cilium/blob/v1.18.17/pkg/labels/cidr.go#L101-L109)); Azure CNI powered by Cilium runs both releases ([supported versions](https://learn.microsoft.com/en-us/azure/aks/azure-cni-powered-by-cilium)).
  A set of prefixes reads the same to every engine.
- AWS routes `64:ff9b::/96` to IPv4 in the same VPC, another one or an on-premises network ([NAT64 and DNS64](https://docs.aws.amazon.com/vpc/latest/userguide/nat-gateway-nat64-dns64.html)), so the private ranges' images leave public networks too.
- The management API server is the one judge of a value it would refuse in a tenant's policy; a refusal at start meets the platform once, not every tenant's next pass.

## Rejected

- User namespaces (`hostUsers: false`) as a setting of the operator's configuration — kind does not run such pods ([kind#3436](https://github.com/kubernetes-sigs/kind/issues/3436)), so no CI job could cover it, and a pod fails to start on a node whose kernel or runtime lacks them.
- A user per tenant — it needs a range per namespace that Lodia does not own.
- An `emptyDir` for `/tmp` on every container — no component writes there with Lodia's flags, and a refused flag says why instead.
- `0.0.0.0/0` and `::/0` with the private ranges as excepts, as Gardener writes them ([peers.go](https://github.com/gardener/gardener/blob/v1.155.2/pkg/controller/networkpolicy/peers.go#L14-L35)) — the AWS agent and Cilium 1.17 and 1.18 turn that form into a deny of DNS or an admission of every address.
- Rules by port to the excepted ranges, beside the excepts — they keep DNS on the AWS agent but leave Cilium's `/0`.
- The management API server or the DNS by address — the endpoint's address is the node's or the cloud's, which Cilium's defaults admit through no CIDR rule.
- `64:ff9b::/96` whole out of public networks — on an IPv6-only management cluster it carries every public IPv4 destination too.
- Go checks of each `network` value — they would copy the API server's rules, and differ from them at its next minor.

## Consequences

- kube-apiserver as 65532 runs in Go's secure mode, which prints no goroutine stacks on a fatal error or a `SIGQUIT`; panics its handlers catch are still logged.
  The added capability, and secure mode with it, go once every minor Lodia runs ships kube-apiserver without the file capability ([kubernetes#143393](https://github.com/kubernetes/kubernetes/pull/143393), `todo.md`).
- A tenant namespace cannot enforce `restricted` while etcd-druid's pods lack the fields; `baseline` admits every pod of a control plane.
- An ephemeral debug container in a control plane pod runs as 65532 under the pod's seccomp profile.
- On OpenShift the pods need an SCC that admits 65532 ([operations](../operations.md#pod-security)).
- Every pod of a control plane may dial any address on the DNS ports, the lookups of URL webhooks and issuers included, and etcd's pods any address on the management API's ports.
- The policies hold only where the management cluster's NetworkPolicy implementation enforces ingress and egress, which Lodia cannot tell from the API ([prerequisites](../README.md#installation)); Azure Network Policy Manager drops a policy with an IPv6 `ipBlock` whole and is not supported, and the AWS agent admits a pod's own node on every port and leaves its second family unfiltered ([operations](../operations.md#egress-of-a-control-plane)).
- A platform with a private store, webhook or issuer names it in `network.storeEgress` or `network.apiServerEgress` before its tenants use it.

## Code

- `internal/controller/workloads/render.go` — `restricted`, called by `deployment` for the three Deployments; `rehearsalcopy.go` calls it on the copy.
- `api/v1alpha1/controlplane_types.go` — the rules that refuse `cert-dir`, `enable-hostpath-provisioner` and `debug-socket-path`.
- `internal/egress` — the `network` section, its rules by port and public networks.
- `internal/controller/workloads/render.go` — `networkPolicies`; `rehearsalcopy.go` — `copyPolicy`.
- `internal/etcddruid/networkpolicy.go` — the etcd's three policies and `ClientEgress`, the members' client rule Workloads uses.
- `internal/operator/config.go` — `validateNetwork`; `network.go` — `TryNetwork`, the start's dry run; `revision.go` — the section in the digest.
- `.claude/rules/control-plane-pods.md` — the rule for a new container or pod.
