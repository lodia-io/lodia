# A control plane's pods run restricted, and dial only what their policy names

Decided 2026-12-02.

## Decision

- **Every container that Lodia renders meets Pod Security's `restricted`,** as user 65532 and on a read-only root.
  A pod writes only into volumes of its own, so the schema refuses the flags that write elsewhere.
- **Every pod has one NetworkPolicy that names all it may dial.**
- **Pods of the control plane are named by their labels, and the world outside by its public addresses.**
  Public is every address but the private ranges, the reserved `240.0.0.0/4`, link-local with the clouds' metadata service, and the images of these under NAT64.
- **Where no address holds on every network plugin, a rule names the port alone:** the DNS, and for the [server of the public documents](public-discovery.md) the management cluster's API.
- **A platform opens the rest itself,** in the `network` section of the configuration ([how](../operate/namespaces.md#what-the-pods-may-reach)).
  The operator tries those rules by dry run when it starts, and stops if the management API server refuses them.
- **konnectivity's Leases live in the tenant's `kube-public`.**

## Why

- A tenant drives its API server: it names the URL of a webhook or an identity provider, and it may find a flaw in a handler.
  From there nobody should reach the node, the metadata service or the management cluster.
- One user for all containers: the signer's socket is open to its owner alone, and kube-apiserver has to reach it.
- `0.0.0.0/0` with exceptions does not mean the same everywhere.
  Before [#767](https://github.com/aws/aws-network-policy-agent/pull/767) the AWS agent turned each `except` into a deny of every port, DNS included.
  In single-stack mode, Cilium 1.17 and 1.18 read a `/0` of either family as every address of both ([cidr.go](https://github.com/cilium/cilium/blob/v1.18.17/pkg/policy/api/cidr.go#L179-L182)).
  A plain list of prefixes reads the same to all.
- AWS routes `64:ff9b::/96` into private networks, too ([NAT64](https://docs.aws.amazon.com/vpc/latest/userguide/nat-gateway-nat64-dns64.html)).
- In `kube-system`, konnectivity-server could delete any Lease, and with it the one by which Health holds the controller manager.

## Rejected

- **User namespaces (`hostUsers: false`):** kind cannot run such pods ([#3436](https://github.com/kubernetes-sigs/kind/issues/3436)), so no CI job would cover them.
- **A user for each tenant:** it needs a range of user IDs for each namespace, which Lodia does not own.
- **An `emptyDir` for `/tmp`:** nothing writes there with Lodia's flags, and a refused flag says why.
- **The management API by address:** with Cilium's defaults no CIDR rule reaches an API server on a node ([layer3.rst](https://github.com/cilium/cilium/blob/v1.20.5/Documentation/security/policy/layer3.rst?plain=1#L394-L407)).
- **Checks in Go of what the API server checks:** they would copy its rules and fall behind at its next minor.
- **Leaving out `64:ff9b::/96` whole:** on an IPv6-only cluster every public IPv4 address lies there.
- **A namespace of Lodia's own for konnectivity's Leases:** a tenant's administrator could delete it, as nobody can `kube-public` ([admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/namespace/lifecycle/admission.go#L57)).

## Consequences

- A tenant namespace can enforce `restricted`.
- etcd writes to its volume by the volume's group, which [the kubelet or the storage driver sets](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/#delegating-volume-permission-and-ownership-change-to-csi-driver) (`fsGroup`).
  Where neither does, user 65532 has to be able to write there, or no etcd starts.
- Every pod may dial any address on the DNS ports.
- kube-apiserver prints no goroutine stacks on a fatal error: its binary carries a file capability ([#143393](https://github.com/kubernetes/kubernetes/pull/143393)), which puts Go into secure mode (`todo.md`).
- The controller manager logs at each start that it cannot create its FlexVolume directory ([plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/volume/plugins.go#L583-L587)), which is harmless.

## Code

- `internal/podsecurity` — the profile.
- `internal/controller/workloads/render.go` — `restricted`, kube-apiserver's exception, and `networkPolicies`.
  `TestEveryContainerOfEveryPodRunsRestrictedOnAReadOnlyRoot` and `TestEachPolicyHoldsItsPodsWholeEgress` hold them.
- `internal/egress` — public networks, and the rules by port.
- `internal/etcd` — etcd's pods, held by `TestEveryContainerRunsRestrictedOnAReadOnlyRoot`, `TestThePodIsAdmittedWhereTheNamespaceEnforcesRestricted` and `TestThePolicyHoldsTheMembersWholeTraffic`.
- `internal/operator/network.go` — the dry run at the start.
