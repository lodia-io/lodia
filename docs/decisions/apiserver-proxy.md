# A tenant's pods reach their API through a proxy on their node, at an address that never changes

Decided 2026-10-25.

## Decision

- **`apiserver-proxy` runs on every node where pods cannot dial the endpoint itself:** behind a Gateway, and behind a load balancer whose IP address the spec does not name.
- **It listens on an address that every node holds on its loopback**, `240.0.0.1:6443` by default.
  That address is the endpoint of the tenant's `kubernetes` Service for good.
- **Tenant writes that endpoint**, and the API servers run with `--endpoint-reconciler-type=none`.
- **Through a Gateway the proxy opens a tunnel:** a TLS session to the hostname `tunnel`, which carries the pod's own session as it is.
  Beside each API server `lodia-exec serve` ends it, and takes only clients with a certificate of the tenant's tunnel CA.

## Why

- A pod that dials the `kubernetes` Service names no tenant in its TLS, so a shared Gateway could not tell where to send it.
- An address that every node holds needs no rewritten packets, and works before the CNI does.
  But a node answers ARP for what is on its loopback ([ip-sysctl.rst](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L2063-L2075)), so a private address could take the place of a neighbour's.
  `240.0.0.0/4` is reserved and not to be forwarded ([RFC 6890](https://www.rfc-editor.org/rfc/rfc6890#section-2.2.2)).
- kube-apiserver's own reconciler keeps one record for each address, and all replicas of a tenant advertise the same.
  One that stops takes the record away ([lease.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controlplane/reconcilers/lease.go#L227-L234)), so every rollout would refuse the tenant's pods for a while.
- kube-proxy skips a slice of host names ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.2/staging/src/k8s.io/api/discovery/v1/types.go#L40-L50)) and never tries a second address, so Lodia resolves no name into the endpoint.
  A load balancer may report a name, so only an address in the spec goes in.
- Without a client certificate anyone who reaches the Gateway could hold all of the tunnel's sessions and lock the pods out.
  It has a CA of its own, since kubelets accept a client of the cluster CA, and the API server one of the client CA.
- That certificate lives 90 days: a stolen one opens only sessions, while an expired one takes the API from every pod.

## Rejected

- **A private address as the default, such as `172.20.0.1`:** networks use that range.
- **A default for IPv6:** a unique local address has to be random ([RFC 4193](https://www.rfc-editor.org/rfc/rfc4193#section-3.2)), and a schema cannot draw one.
  Such a tenant names its own.
- **TLS that ends on the Gateway:** a Gateway that cannot mix such a listener with passthrough on port 443 refuses them all ([GEP-2643](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/geps/gep-2643/index.md#L407-L408)).
- **A PROXY header or HTTP CONNECT in place of the second TLS session**, as [Gardener](https://github.com/gardener/enhancements/blob/main/geps/0030-apiserver-proxy/README.md) has it: the Gateway would need filters that the Gateway API does not define.
- **`KUBERNETES_SERVICE_HOST` set by a webhook:** whoever dials the Service needs the proxy all the same.
- **The scope `host` for the address, or a dummy device:** either would keep the kubelet from probing pods from `240.0.0.1`, which [AWS's network policies](https://github.com/aws/aws-network-policy-agent/blob/v1.6.1/pkg/fwruleprocessor/fw_rule_processor.go#L440-L451) [drop](../guides/join-nodes.md#what-the-cluster-has-to-allow).
  But the first can [take the API](https://github.com/cilium/cilium/commit/7638b511a23a9e38619c53dd350cfea1781084c8) from pods behind Cilium before 1.19, and not every node [loads](https://docs.mirantis.com/mke/3.8/ops/tshoot-cluster/tshoot-nodelocaldns.html) the second's module.
- **Envoy or HAProxy as the proxy:** a small Go program does.
- **One container for the address and the proxy:** the first takes `NET_ADMIN`, and a proxy broken into would own the node's network.
- **The way to the API as the proxy's liveness:** an outage of the control plane would restart every proxy, and the backoff would outlast it.
- **`/readyz` as its readiness:** an outage of etcd would turn every proxy not ready, which no node can mend.
- **Dialing the endpoint's addresses side by side:** no measurement asks for it.

## Consequences

- No Service selects the proxy, so one that is not ready still serves.
  Readiness steers only its rollout and `AddonsAvailable`.
- Kubelets and kube-proxy dial the public endpoint itself.
- Behind a Gateway each connection of a pod carries a second TLS session.
  The nightly `TestGatewayOverhead` holds it to 2.2 times what a direct request takes.
- An endpoint edited in the tenant comes back within a minute, or with the release that the tenant waits for.

## Code

- `cmd/lodia-exec`, `internal/tunnel` — `addr`, `proxy`, `probe` and `serve`.
- `internal/controller/tenant/manifests/apiserver-proxy.yaml`, `endpoints.yaml` — the proxy and the endpoint, held by `render_test.go` and `proxy_test.go`.
- `api/v1alpha1/names.go` — `NodeProxy`, where the proxy runs, and `DefaultAdvertiseAddress`.
- `test/e2e/gateway_test.go` — `TestGatewayGate`, a pod's way through the tunnel.
