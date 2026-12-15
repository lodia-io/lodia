# What came before

Before we designed Lodia, we studied the projects that already run Kubernetes control planes as a service.
They are the reason this space works at all, and most of what Lodia does was first done by one of them.

## The projects

As of November 2026:

| Project | Control planes | Nodes |
|---|---|---|
| [Kamaji](https://kamaji.clastix.io/concepts/tenant-control-plane/) | Deployments on a management cluster; etcd, SQL or NATS | `kubeadm join` or Cluster API |
| [Gardener](https://gardener.cloud/docs/gardener/concepts/architecture/) | pods in seed clusters, an etcd per cluster | machines that Gardener creates |
| [HyperShift](https://github.com/openshift/hypershift/blob/main/ARCHITECTURE.md) | hosted OpenShift, an etcd per cluster | node pools through Cluster API, or your own |
| [k0smotron](https://docs.k0smotron.io/stable/) | k0s in StatefulSets | k0s join tokens or Cluster API |
| [vCluster](https://www.vcluster.com/docs/vcluster/deploy/worker-nodes/private-nodes/), with private nodes | one container per cluster | a join script based on kubeadm |
| [Kubermatic KKP](https://docs.kubermatic.com/kubermatic/main/architecture/) | seed clusters, an etcd per cluster | its machine-controller |
| [k3k](https://github.com/rancher/k3k/blob/v1.2.1/README.md) | K3s in pods | the host cluster's nodes, pods, or your machines |
| [teuto.net's provider](https://github.com/teutonet/cluster-api-provider-hosted-control-plane/blob/v1.8.0/README.md) | Deployments for Cluster API, an etcd per cluster | Cluster API machines |

## What Lodia took

- **From Kamaji:** control planes as ordinary workloads, and nodes that join with `kubeadm`.
- **From Gardener:** etcd-druid with its continuous backups, maintenance windows, staged rotations, one address for many clusters by SNI, and the idea of a watchdog for nodes that are cut off.
- **From HyperShift:** a Deployment for each component, and its rules for keeping tenants apart.
- **From KKP:** backups and restores as objects.
- **From Cluster API:** the contract that Lodia's own provider implements.

## What Lodia does about common troubles

| The trouble | What Lodia does |
|---|---|
| A renewed certificate restarts the whole control plane | restarts only the component that cannot reload it |
| A shared store makes tenants depend on each other | gives each cluster [its own etcd](concepts/etcd.md) |
| A load balancer per cluster costs the most | puts many clusters behind [one Gateway](install/endpoints.md) |
| A broken link makes Kubernetes evict healthy pods | [stops the controller manager](concepts/silent-nodes.md) of a cluster of two or more nodes until they are back |
| A new release of the operator restarts every cluster at once | updates a few at a time, [each in its window](install/upgrade.md) |
| An upgrade fails half-way | [rehearses it](concepts/rehearsed-upgrades.md) on a copy first |
| An admission webhook that is down blocks every change | has none: the API server checks objects by itself |
