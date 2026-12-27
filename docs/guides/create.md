---
description: "Create a hosted Kubernetes control plane from one ControlPlane object: version, endpoint, networks and high availability."
---

# Create a cluster

```yaml
apiVersion: lodia.io/v1alpha1
kind: ControlPlane
metadata:
  name: prod-eu
  namespace: team-a
spec:
  version: v1.38.0
  endpoint:
    loadBalancer: {}
  networking:
    serviceCIDRs: [10.96.0.0/16]
    podCIDRs: [10.244.0.0/16]
```

Apply it, and wait until it is ready:

```sh
kubectl create namespace team-a
kubectl apply -f prod-eu.yaml
kubectl -n team-a wait controlplane/prod-eu --for=condition=Ready --timeout=10m
```

That is a whole control plane, with an etcd from the default `DatastoreClass`.
Next, [join nodes](join-nodes.md) and [get a kubeconfig](access.md).

If it does not become ready, the message of `Ready` names the part that is stuck:

```sh
kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}'
```

## Decide before you create it

These cannot change later:

- the kind of [endpoint](../install/endpoints.md), and its names;
- everything in `networking`: the address ranges for Services and pods, and `clusterDomain`;
- `datastoreClassName`;
- `apiServer.certSANs`, other names under which people reach the API;
- `apiServer.encryption.provider`, which is `secretbox` by default.

Keep the ranges apart from each other and from your nodes' network.
Every node takes a /24 of the pods' range, so a /16 is enough for 256 nodes.

The name has at most 32 characters and starts with a letter.

Behind a Gateway, or a load balancer whose IP address you did not name, the cluster's pods find their API at `240.0.0.1`.
If your network uses that address, or the first range for Services is IPv6, set another one in `apiServer.advertiseAddress`.
It cannot change later either.

## Make it highly available

```yaml
spec:
  highAvailability:
    failureTolerance: Node
```

Every component then runs twice and etcd three times, each copy on another node, so you need at least three nodes.

`Zone` spreads them over zones, too, and needs three.
With two, the third member of etcd never starts, and the loss of either zone stops the API.
Each release of Lodia then waits until you [ask for it](../install/upgrade.md#how-it-reaches-your-clusters).

Draining a node then takes one copy at a time.
When a node is lost without a drain, some requests to the API fail for up to three minutes.
Without high availability, a drain of etcd's node stops the API until etcd runs elsewhere.
One of the API server's node stops it only if the new pod is not ready within 15 seconds, for example while its image is pulled.
The loss of the API server's node stops it for about a minute, and the loss of etcd's until [you act](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost).
cluster-autoscaler drains the nodes that it removes, too.
`apiServer.replicas` alone adds pods, but does not spread them.

You can add this to a running cluster without an outage.
Taking it away again stops the API for about 20 seconds.
To go from `Node` to `Zone` or back, take it away first and then add it again.

## Pause Lodia

`spec.paused: true` makes Lodia leave the cluster alone while you look into something.
The cluster goes on running, but nothing is renewed, upgraded or repaired.
Nor does Lodia then keep the pods of [silent nodes](../concepts/silent-nodes.md) in place: never pause a cluster whose nodes are cut off.
A deletion, a `Backup` and a rotation wait, and a `Backup` under way can fail after a day.
A `KubeconfigRequest` is still answered, and a [component's token](access.md#for-a-component) still issued, renewed or ended.

Behind a Gateway, do not leave it paused for more than a month.
Then the certificate of the proxy on the nodes can expire, and the cluster's pods lose the API.
