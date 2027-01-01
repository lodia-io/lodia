# A tenant's pods reach their API through a proxy on their node, at an address that never changes

Decided 2027-01-01.

## Decision

- **`apiserver-proxy` runs on every node where pods cannot dial the endpoint itself:** behind a Gateway, and behind a load balancer whose IP address the spec does not name.
- **It listens on an address that every node holds on its loopback**, `240.0.0.1:6443` by default: the endpoint of the tenant's `kubernetes` Service for good.
- **Tenant writes that endpoint**, and the API servers run with `--endpoint-reconciler-type=none`.
- **Through a Gateway the proxy opens a tunnel:** a TLS session to the hostname `tunnel`, which carries the pod's own as it is.
  It checks the certificate against the tenant's `kube-root-ca.crt`.
  Beside each API server `lodia-exec serve` ends it, and asks for no client certificate.
- **[What stops a flood](../install/endpoints.md#gateway) stands before the Gateway:** at `api`, `tunnel` and `konnectivity` alike an outsider can take the [1,024 connections](https://github.com/envoyproxy/envoy/blob/v1.40.2/api/envoy/config/cluster/v3/circuit_breaker.proto#L77-L79) that one Envoy allows a route by default.

## Why

- A pod that dials the `kubernetes` Service names no tenant in its TLS, so a shared Gateway could not route it.
- An address that every node holds needs no rewritten packets, and works before the CNI does.
  But a node [answers ARP](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L2063-L2075) for what is on its loopback, so a private one, which networks use, could take a neighbour's place.
  `240.0.0.0/4` is [reserved](https://www.rfc-editor.org/rfc/rfc6890#section-2.2.2) and not to be forwarded.
- kube-apiserver's reconciler keeps one record for an address, and all replicas advertise the same.
  One that stops [takes it away](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controlplane/reconcilers/lease.go#L227-L234), so every rollout would refuse pods for a while.
- kube-proxy [skips a slice of host names](https://github.com/kubernetes/kubernetes/blob/v1.37.2/staging/src/k8s.io/api/discovery/v1/types.go#L40-L50) and never tries a second address, so only an address in the spec goes in, and no name that a load balancer reports.
- **The tunnel gives nobody a right:** it leads to its API server's port alone, which `api` shows to everybody.
- **`serve` gives a session's sockets buffers of a fixed size:** the kernel's [grow to megabytes](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L1160-L1166), so 130 clients that read nothing took 512Mi.
  One connection 1 ms away gets 100 MiB a second, not 350.
- **What a client does not read stays with the API server:** some 0.9 MiB a session, as at `api`, or 0.5 if it read nothing, twice as much as there.
  `serve` announces a network's segment, by which the kernel [sizes that socket](https://github.com/torvalds/linux/blob/v6.17/net/ipv4/tcp_input.c#L440-L470): by the loopback's it would be 2.7.

## Rejected

- **A default for IPv6:** a unique local address has to be [random](https://www.rfc-editor.org/rfc/rfc4193#section-3.2), and a schema cannot draw one.
- **TLS that ends on the Gateway:** a Gateway that cannot mix such a listener with passthrough on port 443 [refuses them all](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/geps/gep-2643/index.md#L407-L408).
- **A client certificate for the tunnel:** it held off 100 new connections a second, and not 2,000.
  It needs a CA, a rotation and a key on every node, and its end takes the API from every pod.
- **HTTP CONNECT, as [Gardener](https://github.com/gardener/gardener/blob/v1.156.1/pkg/component/networking/apiserverproxy/templates/envoy.yaml.tpl#L54-L59) has it, or a PROXY header, as [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.89/hypershift-operator/controllers/nodepool/apiserver-haproxy/assets/haproxy.cfg#L34-L40) can send:** the Gateway would need filters that the Gateway API does not define.
- **`KUBERNETES_SERVICE_HOST` set by a webhook:** whoever dials the Service needs the proxy all the same.
- **The scope `host` for the address, or a dummy device:** either would keep the kubelet from probing pods from `240.0.0.1`, which [AWS's network policies](https://github.com/aws/aws-network-policy-agent/blob/v1.6.1/pkg/fwruleprocessor/fw_rule_processor.go#L89-L93) [drop](../guides/join-nodes.md#what-the-cluster-has-to-allow).
  The first can [take the API](https://github.com/cilium/cilium/commit/7638b511a23a9e38619c53dd350cfea1781084c8) from pods behind Cilium before 1.19, and not every node [loads](https://docs.mirantis.com/mke/3.8/ops/tshoot-cluster/tshoot-nodelocaldns.html) the second's module.
- **One container for the address and the proxy:** the first takes `NET_ADMIN`, and a proxy broken into would own the node's network.
- **`/readyz` as the proxy's readiness, or the way to the API as its liveness:** an outage would turn each not ready, or restart it with a backoff that lasts longer.
- **Envoy or HAProxy as the proxy:** a small Go program does.

## Consequences

- No Service selects the proxy, so one that is not ready still serves.
  Readiness steers only its rollout and `AddonsAvailable`.
- Kubelets and kube-proxy dial the public endpoint itself.
- Behind a Gateway each connection of a pod carries a second TLS session.
- An endpoint edited in the tenant comes back within a minute.

## Code

- `cmd/lodia-exec`, `internal/tunnel` — `addr`, `proxy`, `probe` and `serve`.
- `internal/controller/tenant/manifests/apiserver-proxy.yaml`, `endpoints.yaml` — the proxy and the endpoint.
- `api/v1alpha1/names.go` — `NodeProxy`, where the proxy runs, and `DefaultAdvertiseAddress`.
- `test/e2e/gateway_test.go` — `TestGatewayGate`, a pod's way through the tunnel.
