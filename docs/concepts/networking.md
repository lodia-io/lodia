---
search_title: "Hosted control plane for nodes behind NAT or a firewall"
description: "How nodes behind NAT or a firewall reach a hosted control plane: they open every connection, and konnectivity carries the way back."
---

# Networking

Nodes open every connection to the control plane, and it opens none to them.
So a node may sit behind a firewall or a home router and needs no open port.

```mermaid
flowchart LR
  subgraph node["a node, anywhere"]
    kubelet
    agent["konnectivity agent"]
    pod["a pod"] --> proxy["apiserver-proxy"]
  end
  subgraph m["management cluster"]
    gw["the endpoint<br/>Gateway or load balancer"]
    gw --> api["API server"]
    gw --> k["konnectivity server"]
  end
  kubelet --> gw
  agent --> gw
  proxy --> gw
```

## From a node to the API

The kubelet calls the cluster's [endpoint](../install/endpoints.md), an address of the management cluster.

## From the API to a node

`kubectl logs` and `exec`, and webhooks inside the cluster, go the other way.
For them an agent on the node keeps a tunnel open to the control plane, and the API server sends its requests back through it.
This is [konnectivity](https://kubernetes.io/docs/tasks/extend-kubernetes/setup-konnectivity/), a part of Kubernetes.
While no agent is connected, `logs`, `exec`, webhooks and aggregated APIs such as `metrics.k8s.io` fail, and the rest of the API works.

## From a pod to the API

A pod calls the Service `kubernetes`, as in any cluster.
Where the call goes from there depends on the endpoint:

- **A load balancer whose IP address you named, or a node port:** straight to it.
- **A Gateway, or any other load balancer:** to `apiserver-proxy`, a small pod of Lodia's on every node, which passes it on.

The proxy is there because many clusters share a Gateway's address, and a pod cannot say which of them it wants.
It carries up to 1,000 connections on each node, and up to 128 from one address.
All pods on the node's own network count as one address.

## One address for many clusters

Behind a Gateway all clusters share one IP address and port 443.
A client names the cluster in its first TLS message, and the Gateway passes the connection on by that name, without decrypting it.
Each cluster takes three names: for the API, for konnectivity and for the proxies.

## Inside the management cluster

A control plane's pods may reach only what they need: the DNS, each other, the bucket, public addresses and, for etcd, the management cluster's API.
[Prepare a namespace](../operate/namespaces.md#what-the-pods-may-reach) says how to allow more.
