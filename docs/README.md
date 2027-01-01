# Lodia

Lodia is an open-source operator for hosted Kubernetes control planes.
It runs each cluster's API server, controller manager, scheduler and etcd as pods on one management cluster, from one `ControlPlane` object, and worker nodes anywhere join with `kubeadm`.

Lodia keeps each control plane running, certified and up to date.
In its fields and messages Lodia calls such a cluster a tenant.

```mermaid
flowchart LR
  n1["nodes of A<br/>in a cloud"] -- ":443" --> A
  n2["nodes of B<br/>in your own rack"] -- ":443" --> B
  subgraph m["management cluster"]
    A["cluster A<br/>API server · etcd"]
    B["cluster B<br/>API server · etcd"]
    L["Lodia"] --> A
    L --> B
  end
```

## Where to go

| You want to | Read |
|---|---|
| try it on one machine | [Get started](getting-started.md) |
| set up a management cluster | [Install Lodia](install/README.md) |
| run clusters | [Create a cluster](guides/create.md), [Join nodes](guides/join-nodes.md), [Upgrade Kubernetes](guides/upgrade-kubernetes.md) |
| give people and components access | [Give people and components access](guides/access.md) |
| find out what an alert means | [Alerts](operate/alerts.md) |
| end what has leaked, or mend a lost key | [Rotate credentials](guides/rotate-credentials.md), [A CA key is lost](runbooks/ca-key.md) |
| look up a field | [API](reference/api.md) |

## What stays yours

Lodia runs control planes and nothing else.
You bring:

- the machines and their operating systems;
- the network plugin and the other add-ons of each cluster;
- the Gateway or the load balancer that nodes connect to;
- a bucket for backups.

## Status

Every release so far is a pre-release, and the `v1alpha1` API may still change between two of them.
The [roadmap](roadmap.md) says what is ready and what comes next.
