---
search_title: "Hosted control planes: Kamaji vs k0smotron vs HyperShift"
description: "Lodia beside Kamaji, HyperShift, k0smotron, Gardener, vCluster, Kubermatic KKP and k3k: the datastore, nodes, licence and releases of each."
---

# Lodia and other hosted control planes

A hosted control plane runs as pods on a management cluster instead of on machines of its own.
Several open-source projects do that, and most of what Lodia does was first done by one of them.
Here is how they differ.

## Side by side

As of December 2026, as each project describes itself:

| Project | Kubernetes | Datastore | Nodes | Licence | Stable releases |
|---|---|---|---|---|---|
| **Lodia** | upstream | [an etcd per cluster](concepts/etcd.md) | [`kubeadm join`](guides/join-nodes.md), or Cluster API | Apache 2.0 | none yet, only [alphas](reference/versions.md#lodia) |
| [Kamaji](https://kamaji.clastix.io/concepts/tenant-control-plane/) | upstream | etcd, MySQL, PostgreSQL or, still experimental, NATS, [shared or one per cluster](https://kamaji.clastix.io/concepts/datastore/) | [`kubeadm join`](https://kamaji.clastix.io/concepts/tenant-worker-nodes/), or Cluster API | [Apache 2.0](https://github.com/clastix/kamaji/blob/master/LICENSE) | [by subscription](https://kamaji.clastix.io/reference/versioning/#stable-releases); edge releases every week, which it calls generally production ready |
| [HyperShift](https://github.com/openshift/hypershift/blob/main/ARCHITECTURE.md) | OpenShift | an etcd per cluster | node pools, in a cloud or on [your own machines](https://github.com/openshift/hypershift/blob/main/docs/content/how-to/agent/create-agent-cluster.md) | [Apache 2.0](https://github.com/openshift/hypershift/blob/main/LICENSE) | production asks for [Red Hat's product](https://github.com/openshift/hypershift/blob/main/docs/content/reference/versioning-support.md#production-use-cases) |
| [k0smotron](https://docs.k0smotron.io/stable/) | k0s | [an etcd per cluster](https://docs.k0smotron.io/stable/etcd/), [SQL](https://docs.k0smotron.io/stable/ha/) or, still experimental, [NATS](https://docs.k0smotron.io/stable/nats/) | [k0s join tokens](https://docs.k0smotron.io/stable/join-nodes/), or Cluster API | [Apache 2.0](https://github.com/k0sproject/k0smotron/blob/main/LICENSE) | [yes](https://github.com/k0sproject/k0smotron/releases) |
| [Gardener](https://gardener.cloud/docs/gardener/concepts/architecture/) | upstream | [two etcds per cluster](https://gardener.cloud/docs/gardener/concepts/etcd/) | machines that Gardener creates | [Apache 2.0](https://github.com/gardener/gardener/blob/master/LICENSE) | [yes](https://github.com/gardener/gardener/releases) |
| [Kubermatic KKP](https://docs.kubermatic.com/kubermatic/main/architecture/) | upstream | an etcd per cluster | machines that KKP creates, or [`kubeadm join`](https://docs.kubermatic.com/kubermatic/main/) | Apache 2.0, and a paid [Enterprise Edition](https://github.com/kubermatic/kubermatic#editions) | [yes](https://github.com/kubermatic/kubermatic/releases) |
| [vCluster](https://www.vcluster.com/docs/vcluster/deploy/worker-nodes/private-nodes/) | upstream | [SQLite, etcd or SQL](https://www.vcluster.com/docs/vcluster/configure/vcluster-yaml/control-plane/components/backing-store/) | the host cluster's, or your own by a join script | Apache 2.0; nodes of your own take [its free plan, and SQL a paid one](https://www.vcluster.com/docs/vcluster/overview/oss-vs-free) | [yes](https://github.com/loft-sh/vcluster/releases) |
| [k3k](https://github.com/rancher/k3k/blob/v1.2.1/docs/advanced-usage.md) | K3s | etcd in the server pods | the host cluster's, pods, or your own | [Apache 2.0](https://github.com/rancher/k3k/blob/main/LICENSE) | [yes](https://github.com/rancher/k3k/releases) |
| [teuto.net's provider](https://github.com/teutonet/cluster-api-provider-hosted-control-plane/blob/v1.8.0/README.md) | upstream | an etcd per cluster | Cluster API machines | AGPL 3.0, on `main` with [a permission](https://github.com/teutonet/cluster-api-provider-hosted-control-plane/blob/main/LICENSE-EXCEPTION) for software that only uses its API | [yes](https://github.com/teutonet/cluster-api-provider-hosted-control-plane/releases) |

## Which one fits

- **Lodia:** nodes that you do not own, far away, behind links that break.
  Each cluster keeps its own etcd, and a small team looks after all of them.
- **Kamaji,** the closest to Lodia: many clusters on one shared datastore, or their state in MySQL or PostgreSQL.
- **HyperShift:** clusters that have to be OpenShift.
- **k0smotron:** clusters that have to be k0s.
- **Gardener or KKP:** a whole platform, which also creates the machines in each cloud.
- **vCluster or k3k:** tenants that may share the nodes of one cluster.
- **teuto.net's provider:** a fleet that is already in Cluster API, behind one Gateway.

Lodia is alpha, and [its API may still change](roadmap.md): do not build production on it yet.

## What Lodia does about common troubles

| The trouble | What Lodia does |
|---|---|
| An upgrade fails half-way | [rehearses it](concepts/rehearsed-upgrades.md) on a copy first |
| A broken link makes Kubernetes evict healthy pods | [stops the controller manager](concepts/silent-nodes.md) of a cluster of two or more nodes until they are back |
| A backup does not restore on the day it is needed | [restores the snapshots](concepts/rehearsed-restores.md) of each cluster once a day |
| A shared store makes tenants depend on each other | gives each cluster [its own etcd](concepts/etcd.md) |
| A load balancer per cluster costs the most | puts many clusters behind [one Gateway](install/endpoints.md) |
| A renewed certificate restarts the whole control plane | restarts only the component that cannot reload it |
| A new release of the operator restarts every cluster at once | updates a few at a time, [each in its window](install/upgrade.md) |
| An admission webhook that is down blocks every change | has none: the API server checks objects by itself |

## What Lodia took

- **From Kamaji:** control planes as ordinary workloads, and nodes that join with `kubeadm`.
- **From Gardener:** etcd-druid with its continuous backups, maintenance windows, staged rotations, one address for many clusters by SNI, and the idea of a watchdog for nodes that are cut off.
  Its token requestor is the model for [a component's credential](guides/access.md#for-a-component).
- **From HyperShift:** a Deployment for each component, and its rules for keeping tenants apart.
- **From KKP:** backups and restores as objects.
- **From Cluster API:** the contract that Lodia's own provider implements.
