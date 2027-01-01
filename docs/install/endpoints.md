---
description: "Expose the API servers of many Kubernetes clusters: one shared Gateway with TLS passthrough, a load balancer for each, or a node port."
---

# Choose an endpoint

The endpoint is the address at which nodes, people and pods reach a cluster's API.
A cluster keeps its kind of endpoint for life, so choose before you create it.

| | Gateway | Load balancer | Node port |
|---|---|---|---|
| Good for | many clusters | a few clusters | trying Lodia out |
| Addresses | one for all clusters | one or two for each | a node of the management cluster |
| You need | a Gateway and DNS names | a provider of load balancers | nothing |

## Gateway

Install the [Gateway API](https://gateway-api.sigs.k8s.io/) 1.5 or newer and an implementation that passes TLS through by name, with a `TLSRoute`.
Do it before you install Lodia, or restart Lodia afterwards: it looks for them only when it starts.

Lodia is tested on every change with [Envoy Gateway](https://gateway.envoyproxy.io/), which has to be 1.8 or newer.
Cilium, Istio, kgateway, agentgateway, NGINX Gateway Fabric and Traefik pass the same part of the Gateway API's conformance tests.

One Gateway serves all clusters:

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: tenants
  namespace: gateway
spec:
  gatewayClassName: envoy
  listeners:
  - name: tls
    protocol: TLS
    port: 443
    hostname: "*.k8s.example.com"
    tls: {mode: Passthrough}
    allowedRoutes:
      namespaces: {from: All}
```

Point `*.k8s.example.com` at its address, in a DNS that your nodes and the management cluster can ask, since Lodia checks the endpoint by its names.
Every cluster then takes three names of its own:

```yaml
spec:
  endpoint:
    gateway:
      parentRef: {name: tenants, namespace: gateway, sectionName: tls}
      hostnames:
        apiServer: api.prod-eu.k8s.example.com
        konnectivity: konnectivity.prod-eu.k8s.example.com
        tunnel: tunnel.prod-eu.k8s.example.com
```

Never rename that listener or change its port: every cluster that uses it would lose its routes.

Allow nobody but Lodia to create `TLSRoute`s in the namespaces that the listener admits, here all of them: a route can take another cluster's name.
A name belongs to the cluster that took it first.
If tenants could pick each other's names, [bind the names to namespaces](../operate/namespaces.md#names-behind-a-shared-gateway).

Whoever reaches the Gateway can hold so many connections to one of these names that nodes, people or pods get no new one.
Stop that before the Gateway: with [`loadBalancerSourceRanges`](#load-balancer) of its Service, which [Envoy Gateway](https://gateway.envoyproxy.io/docs/api/extension_types/#kubernetesservicespec) takes from an `EnvoyProxy`, or with your provider's protection from floods.

Give the Gateway an idle timeout, or an Envoy can keep the connection of a client that has left for an hour:

```yaml
apiVersion: gateway.envoyproxy.io/v1alpha1
kind: ClientTrafficPolicy
metadata:
  name: tenants
  namespace: gateway
spec:
  targetRefs:
  - {group: gateway.networking.k8s.io, kind: Gateway, name: tenants}
  timeout:
    tcp: {idleTimeout: 10m}
```

That also cuts off a client silent for that long, which kubelets and konnectivity's agents never are.
Istio has [one](https://istio.io/latest/docs/reference/config/networking/destination-rule/#ConnectionPoolSettings-TCPSettings-idle), NGINX Gateway Fabric sets ten minutes itself, and the others have none.

## Load balancer

```yaml
spec:
  endpoint:
    loadBalancer: {}
```

Lodia makes two Services of type `LoadBalancer`: one for the API on port 443, and one for konnectivity on port 8132.
The cluster takes the addresses that they get.
If an address changes later, the cluster follows, but nodes that have joined go on calling the old one.

To keep an address for good, [name it yourself](addresses.md) when you create the cluster.
You cannot add it later.

Annotations for the provider go under `annotations` and once more under `konnectivity.annotations`.
If the second set is missing, an internal cluster gets a public address for konnectivity.

`loadBalancerSourceRanges` limits who may connect.
The list has to hold the cluster's nodes, the people who use it, and the management cluster, from which Lodia checks the endpoint.
If you named an IP address, add the cluster's pods.

### The caller's address

A node of the management cluster usually passes a request on under its own address, which the [audit log](../guides/audit.md#who-made-a-request) then names.
`externalTrafficPolicy: Local` keeps the caller's, and the loss of a node then cuts connections to the API only of clusters with an API server on it.

Set it only with [high availability](../guides/create.md#make-it-highly-available), and with a load balancer whose health check is quick.
An API server that is told to stop serves for 15 seconds more, and the check has to give its node up well before that:

- **Google Cloud:** after [6 seconds](https://github.com/kubernetes/ingress-gce/blob/c54c06e38302/pkg/l4/healthchecks/healthchecksl4.go#L46-L57) with the class `networking.gke.io/l4-regional-external`.
  Reserve the address before you change the policy, or [you may get another](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/service-load-balancer-parameters).
- **Azure:** after [10 seconds](https://github.com/kubernetes-sigs/cloud-provider-azure/blob/v1.37.7/pkg/consts/consts.go#L526-L531).

Elsewhere keep `Cluster`, the default:

- **AWS:** a Network Load Balancer gives a node up after [20 seconds](https://github.com/kubernetes-sigs/aws-load-balancer-controller/blob/v3.8.0/pkg/service/model_builder.go#L162-L168), and finds only the API servers [in its own zones](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/network-load-balancers.html).
- **MetalLB and Cilium:** where both Services share an address, [MetalLB](https://github.com/metallb/metallb/blob/v0.16.2/internal/allocator/k8salloc/k8salloc.go#L23-L30) and [Cilium](https://github.com/cilium/cilium/blob/v1.20.6/operator/pkg/lbipam/service_store.go#L117-L122) take it away from the API at once.
  In layer 2 MetalLB loses connections at a rollout, and Cilium [can lose all](https://github.com/cilium/cilium/blob/v1.20.6/Documentation/network/l2-announcements.rst?plain=1#L84-L85).

## Node port

```yaml
spec:
  endpoint:
    nodePort: {}
```

The address is that of one node of the management cluster.
When that node goes away, the address changes, and every node of the cluster has to be pointed at the new one.
