---
search_title: "Join worker nodes to a hosted control plane with kubeadm"
description: "Join worker nodes to a hosted control plane with kubeadm join, from any cloud, data centre or edge, behind a firewall too."
---

# Join nodes

A node is any Linux machine with a container runtime, `kubelet` and `kubeadm` ([how to install them](https://kubernetes.io/docs/setup/production-environment/tools/kubeadm/install-kubeadm/)).
Lodia installs nothing on it.

Print the command, with a [kubeconfig](access.md) that has `ClusterAdmin`.
Do it on a Linux machine, since there is no `kubeadm` for a Mac, but not on the node, which should never hold that kubeconfig:

```sh
kubeadm token create --print-join-command --kubeconfig prod-eu.kubeconfig
```

Then run what it printed on the node, as root.
On a machine that was a node before, run `kubeadm reset` first, and delete its old Node: while that one still says `Ready`, the join is refused.
The labels and taints that you gave it go with it, so note them first.

```sh
kubectl --kubeconfig prod-eu.kubeconfig delete node <name>
```

After a refused join run `kubeadm reset` once more, since it leaves files behind.
A command from before a [rotation of the cluster CA](rotate-cluster-ca.md#after-the-rotation) is refused, since it pins the old one: print another.

The node is `Ready` once the cluster has a network plugin.
Lodia does not choose one for you: install [the one you like](https://kubernetes.io/docs/concepts/cluster-administration/addons/#networking-and-network-policy), as in any cluster.

```sh
kubectl --kubeconfig prod-eu.kubeconfig get nodes
```

## What a node needs

- **The way out** to the cluster's endpoint, and no way in:
    - a Gateway: port 443;
    - a load balancer: ports 443 and 8132;
    - a node port: both ports in `status.endpoint`.

    If only the first port is open, the node joins, but `logs`, `exec`, webhooks and aggregated APIs such as `metrics.k8s.io` do not work.
    `curl -k https://<the endpoint>/readyz` on the machine should print `ok`.

- **A kubelet** that is not newer than the cluster, and at most three minor versions older.
- **Names that resolve.**
  With an endpoint that has a name, the node's own DNS has to know it.
- **Images** from `registry.k8s.io` and `ghcr.io/lodia-io`.
- **The systemd cgroup driver** in its container runtime.

The token works for 24 hours.
Nodes that joined stay, whatever becomes of it.

Leave the kubelet's `serverTLSBootstrap` off: no Lodia cluster signs those certificates.

## What the cluster has to allow

Lodia runs kube-proxy on every node, and `apiserver-proxy` too, unless the endpoint is a node port or an IP address that you named.
Through the second one, pods [reach their API](../concepts/networking.md#from-a-pod-to-the-api).

- If you label `kube-system` for Pod Security, use `privileged`: both need the node's network.
  With [defaults of your own](admission.md#pod-security) that namespace is exempt.
- A webhook or a policy of yours has to let the users `lodia:operator` and `lodia:bootstrap` through.
- If you limit what pods may reach, allow the address in `status.endpoint.inCluster`, which is `240.0.0.1` with port 6443 by default.
- With AWS's own network plugin, a policy that limits what may reach a pod also drops the kubelet's probes where `apiserver-proxy` runs.
  The pod then turns not ready or restarts: create the cluster with [an IP address that you name](../install/addresses.md#an-ip-address), or take another plugin.
- Pods on Windows and virtual-kubelet nodes cannot reach the API by the name `kubernetes`.
- A node that reaches the outside only through an HTTP proxy cannot give its pods the API.

A network plugin that replaces kube-proxy needs the API before any Service works.
Give it the endpoint itself, and [turn kube-proxy off](components.md#kube-proxy-and-coredns).
For Cilium:

```sh
helm upgrade --install cilium oci://quay.io/cilium/charts/cilium --kubeconfig prod-eu.kubeconfig -n kube-system \
  --set kubeProxyReplacement=true,k8sServiceHost=<the endpoint's name>,k8sServicePort=443,dnsPolicy=Default,ipam.mode=kubernetes
```

## Services of type LoadBalancer

A new cluster knows no cloud.
Services of type `LoadBalancer` get an address once you install your cloud's controller manager in the cluster, or something like MetalLB.
The controllers of your cloud and of its CSI driver can also run beside the cluster, each with [a credential of its own](access.md#for-a-component).

Some clouds, Google's among them, ask every node at port 10256 whether it is healthy.
There, set `addons.kubeProxy.healthzBindAddress: 0.0.0.0:10256`, or the load balancer finds no healthy node.

## Cluster API

With [Lodia's provider](https://github.com/lodia-io/cluster-api-provider-lodia), Cluster API creates the machines and joins them for you: [try it on kind](https://github.com/lodia-io/cluster-api-provider-lodia/blob/main/docs/try-on-kind.md).
