---
description: "Give a hosted control plane a fixed IP address or DNS name that is known beforehand and outlives its load balancer."
---

# Keep an address

A load balancer usually gets an address of its provider's choice.
Name the address yourself if it must be known beforehand, or outlive the load balancer.

You name two: `host` for the API, and `konnectivity.host` for the agents on the nodes.
The annotations ask the provider for them.

## An IP address

Reserve it with the provider first.
Each recipe goes under `spec.endpoint.loadBalancer`.

### MetalLB

```yaml
host: 203.0.113.40
annotations:
  metallb.io/loadBalancerIPs: 203.0.113.40
  metallb.io/allow-shared-ip: prod-eu
konnectivity:
  host: 203.0.113.40
  annotations:
    metallb.io/loadBalancerIPs: 203.0.113.40
    metallb.io/allow-shared-ip: prod-eu
```

Without the shared key the second Service gets no address.

### Google Cloud

```yaml
host: 203.0.113.10
loadBalancerClass: networking.gke.io/l4-regional-external
annotations:
  networking.gke.io/load-balancer-ip-addresses: prod-eu
konnectivity:
  host: 203.0.113.10
  annotations:
    networking.gke.io/load-balancer-ip-addresses: prod-eu
```

`prod-eu` is the name of the reserved address, in the region of the management cluster.

### Azure

```yaml
host: 203.0.113.30
annotations:
  service.beta.kubernetes.io/azure-load-balancer-ipv4: 203.0.113.30
konnectivity:
  host: 203.0.113.30
  annotations:
    service.beta.kubernetes.io/azure-load-balancer-ipv4: 203.0.113.30
```

The public IP has to be in the node resource group of the management cluster, which `az aks show` calls `nodeResourceGroup`, or in the one that `service.beta.kubernetes.io/azure-load-balancer-resource-group` names.

### AWS

```yaml
host: 198.51.100.20
loadBalancerClass: service.k8s.aws/nlb
annotations:
  service.beta.kubernetes.io/aws-load-balancer-scheme: internet-facing
  service.beta.kubernetes.io/aws-load-balancer-subnets: subnet-0a1b2c3d
  service.beta.kubernetes.io/aws-load-balancer-eip-allocations: eipalloc-0a1b2c3d4e5f6a7b8
konnectivity:
  host: 198.51.100.21
  annotations:
    service.beta.kubernetes.io/aws-load-balancer-scheme: internet-facing
    service.beta.kubernetes.io/aws-load-balancer-subnets: subnet-0a1b2c3d
    service.beta.kubernetes.io/aws-load-balancer-eip-allocations: eipalloc-1b2c3d4e5f6a7b8c9
```

This takes the AWS Load Balancer Controller and two Elastic IPs, since a load balancer there serves one Service.
It stands in one zone: for several, use a name and leave the allocations out.
Keep its targets at `instance`, the default, or every start of an API server waits for health checks.
Nothing can check that the addresses match, so check them yourself.

## A name

```yaml
host: api.prod-eu.example.com
annotations:
  external-dns.kubernetes.io/hostname: api.prod-eu.example.com
konnectivity:
  host: konnectivity.prod-eu.example.com
  annotations:
    external-dns.kubernetes.io/hostname: konnectivity.prod-eu.example.com
```

Here [external-dns](https://kubernetes-sigs.github.io/external-dns/), 0.22 or newer, keeps the records.
You can also make them by hand.
The management cluster has to resolve the names, too, since Lodia checks the endpoint by them.

Make a record before the cluster if you can.
A resolver that was told once that a name does not exist goes on saying so for a while.

## When the address does not come

`LoadBalancerReady` says what is wrong.

- `WaitingForLoadBalancer`: there is no address yet.
  It may be taken, or not reserved where the provider looks.
  Where MetalLB or Cilium gives both Services one address, `externalTrafficPolicy: Local` [takes it away](endpoints.md#the-callers-address): remove that.
- `AddressMismatch`: the load balancer took another address.
  Look for a misspelt annotation, or a name that no reserved address has.

Edit the annotations in place: of an endpoint, only they, `loadBalancerSourceRanges` and `externalTrafficPolicy` can change.
On Google Cloud that cuts the cluster's address off for a moment.

Edit all of these where the cluster's manifest is kept: a forced server-side apply, such as Flux's, replaces `loadBalancer` whole, and removes source ranges that somebody added by hand.

If your network translates public addresses into private ones, the two never match: use a name.
