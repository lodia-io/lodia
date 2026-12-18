# Many tenants share one Gateway, which knows each by its hostname

Decided 2026-10-25.

## Decision

- **`spec.endpoint` is exactly one of three** ([choose an endpoint](../install/endpoints.md)): a shared `gateway` for many tenants, a `loadBalancer` for a few, and a `nodePort` for trying Lodia out.
- **Behind the Gateway a tenant has three hostnames:** for its API, for [konnectivity](konnectivity.md), and for [the proxies on its nodes](apiserver-proxy.md).
  Lodia writes a `TLSRoute` for each, and the Gateway passes a connection on by its SNI without decrypting it.
- **The platform owns the Gateway.**
  Lodia only attaches routes to the listener that the spec names.
- **On a Gateway a hostname belongs to the `ControlPlane` that named it first.**
  Another one that names it gets none of its three routes, and `RoutesReady` says who holds it.
- **`spec.endpoint` stays as it was created**, but for a load balancer's annotations and source ranges.

## Why

- A load balancer for each tenant is the cost that grows with the tenants, and providers limit their number.
  Gardener put its clusters behind one for these reasons ([GEP-08](https://github.com/gardener/enhancements/blob/main/geps/0008-shoot-apiserver-via-sni/README.md)).
- Passing TLS through is a core part of the Gateway API, and no secret of a tenant reaches the Gateway.
- To the Gateway API two routes with one hostname are no conflict: the older one gets the traffic ([gateway_types.go](https://github.com/kubernetes-sigs/gateway-api/blob/v1.6.3/apis/v1/gateway_types.go#L459-L469)).
  Envoy Gateway renders both, and Envoy refuses a listener with two chains that match alike ([filter_chain_manager_impl.cc](https://github.com/envoyproxy/envoy/blob/v1.39.5/source/common/listener_manager/filter_chain_manager_impl.cc#L188-L194)).
  We saw the shared listener take no tenant's changes any more, and vanish when Envoy restarted.
- The serving certificate, every person's kubeconfig and every joined node name the endpoint, so a new one would cut the tenant off.

## Rejected

- **A load balancer for each tenant as the rule:** good for a few, too dear for hundreds.
- **A port for each tenant on one address:** it is not 443, and each network of nodes would need a firewall rule for each tenant.

## Consequences

- Nobody but Lodia may create a `TLSRoute` in the namespaces that the listener admits.
  Where tenants do not trust each other, the platform [binds hostnames to namespaces](../operate/namespaces.md#names-behind-a-shared-gateway).
- A load balancer that is made again may get another address.
  The endpoint follows it, and the nodes that joined at the old one are cut off.
  So a tenant that has to outlive its load balancer [names the address](../install/addresses.md) in `host`, when it is created.
- konnectivity has a load balancer of its own.
  When that one moves the agents follow, and `logs`, `exec` and webhooks fail until they do.
- The tokens of ServiceAccounts outlive a change of address, since [their issuer](service-account-issuer.md) names no endpoint.

## Code

- `api/v1alpha1/controlplane_types.go` — `Endpoint` and its rules, held by `TestEndpointTransitions` in `test/api`.
- `internal/controller/workloads/gateway.go`, `internal/fence` — the listener, the routes and the one owner of a hostname, held by `gateway_test.go`.
- `internal/controller/workloads/workloads.go` — the address of a load balancer or a node, held by `loadbalancer_test.go`.
- `test/e2e` — `TestGatewayGate` and `TestLoadBalancerGate`.
