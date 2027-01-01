# A tenant's pods reach their API through a proxy on their node, at an address that never changes

Decided 2027-01-01.

## Decision

- **`apiserver-proxy` runs on every node where pods cannot dial the endpoint itself:** behind a Gateway, and behind a load balancer whose IP address the spec does not name.
- **It listens on an address that every node holds on its loopback**, `240.0.0.1:6443` by default.
  That address is the endpoint of the tenant's `kubernetes` Service for good.
- **Tenant writes that endpoint**, and the API servers run with `--endpoint-reconciler-type=none`.
- **Through a Gateway the proxy opens a tunnel:** a TLS session to the hostname `tunnel`, which carries the pod's own session as it is.
  The proxy checks its certificate against the tenant's own `kube-root-ca.crt`.
  Beside each API server `lodia-exec serve` ends it, and asks for no client certificate.
- **What stops a flood stands before the Gateway**, for the names `api`, `tunnel` and `konnectivity` alike ([how](../install/endpoints.md#gateway)).

## Why

- A pod that dials the `kubernetes` Service names no tenant in its TLS, so a shared Gateway could not tell where to send it.
- An address that every node holds needs no rewritten packets, and works before the CNI does.
  But a node answers ARP for what is on its loopback ([ip-sysctl.rst](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L2063-L2075)), so a private address could take the place of a neighbour's.
  `240.0.0.0/4` is reserved and not to be forwarded ([RFC 6890](https://www.rfc-editor.org/rfc/rfc6890#section-2.2.2)).
- kube-apiserver's own reconciler keeps one record for each address, and all replicas of a tenant advertise the same.
  One that stops takes the record away ([lease.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controlplane/reconcilers/lease.go#L227-L234)), so every rollout would refuse the tenant's pods for a while.
- kube-proxy skips a slice of host names ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.2/staging/src/k8s.io/api/discovery/v1/types.go#L40-L50)) and never tries a second address, so Lodia resolves no name into the endpoint.
- **The tunnel gives nobody a right.**
  It leads to its API server's port alone, which `api` shows to everybody, and the pod's TLS and token inside it are its own.
- **An outsider can do the same at all three names:** hold the [1,024 connections](https://github.com/envoyproxy/envoy/blob/v1.40.2/api/envoy/config/cluster/v3/circuit_breaker.proto#L77-L79) that Envoy allows a route by default, so that new ones are refused.
- **`serve` gives a session's sockets buffers of a fixed size:** the kernel's [grow to megabytes](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L1160-L1166), so 130 clients that read nothing took 512Mi.
  A single connection 1 ms away then gets 100 MiB a second, not 350 or more.
  An ended session counts until its answer is taken, 30 seconds at most.

## Rejected

- **A default for IPv6:** a unique local address has to be random ([RFC 4193](https://www.rfc-editor.org/rfc/rfc4193#section-3.2)), and a schema cannot draw one.
- **TLS that ends on the Gateway:** a Gateway that cannot mix such a listener with passthrough on port 443 refuses them all ([GEP-2643](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/geps/gep-2643/index.md#L407-L408)).
- **A client certificate for the tunnel:** it held off 100 new connections a second, and not 2,000.
  It needs a CA, a rotation and a key on every node, and its end takes the API from every pod.
- **HTTP CONNECT, as [Gardener](https://github.com/gardener/gardener/blob/v1.156.1/pkg/component/networking/apiserverproxy/templates/envoy.yaml.tpl#L54-L59) has it, or a PROXY header, as [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.89/hypershift-operator/controllers/nodepool/apiserver-haproxy/assets/haproxy.cfg#L34-L40) can send:** the Gateway would need filters that the Gateway API does not define.
  Neither proxy shows a credential.
- **`KUBERNETES_SERVICE_HOST` set by a webhook:** whoever dials the Service needs the proxy all the same.
- **The scope `host` for the address, or a dummy device:** either would keep the kubelet from probing pods from `240.0.0.1`, which [AWS's network policies](https://github.com/aws/aws-network-policy-agent/blob/v1.6.1/pkg/fwruleprocessor/fw_rule_processor.go#L89-L93) [drop](../guides/join-nodes.md#what-the-cluster-has-to-allow).
  The first can [take the API](https://github.com/cilium/cilium/commit/7638b511a23a9e38619c53dd350cfea1781084c8) from pods behind Cilium before 1.19, and not every node [loads](https://docs.mirantis.com/mke/3.8/ops/tshoot-cluster/tshoot-nodelocaldns.html) the second's module.
- **One container for the address and the proxy:** the first takes `NET_ADMIN`, and a proxy broken into would own the node's network.
- **The way to the API as the proxy's liveness:** an outage of the control plane would restart every proxy, and the backoff would outlast it.
- **`/readyz` as its readiness:** an outage of etcd would turn every proxy not ready.

## Consequences

- No Service selects the proxy, so one that is not ready still serves.
  Readiness steers only its rollout and `AddonsAvailable`.
- Kubelets and kube-proxy dial the public endpoint itself.
- Behind a Gateway each connection of a pod carries a second TLS session.

## Code

- `cmd/lodia-exec`, `internal/tunnel` — `addr`, `proxy`, `probe` and `serve`.
- `internal/controller/tenant/manifests/apiserver-proxy.yaml`, `endpoints.yaml` — the proxy and the endpoint.
- `api/v1alpha1/names.go` — `NodeProxy`, where the proxy runs, and `DefaultAdvertiseAddress`.
- `test/e2e/gateway_test.go` — `TestGatewayGate`, a pod's way through the tunnel.
