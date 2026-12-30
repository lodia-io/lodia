---
description: "What Lodia can do today as an alpha, what comes next, and what is not planned."
---

# Roadmap

Lodia is alpha: it works and is tested on every change, but its API may still change between releases.

## Ready

- Single and highly available control planes, each with an etcd of its own.
- Endpoints behind a shared Gateway, a load balancer or node ports.
- Nodes that join with `kubeadm` from anywhere.
- [Rehearsed upgrades](concepts/rehearsed-upgrades.md), maintenance windows and automatic patches.
- [Pods that keep running](concepts/silent-nodes.md) while a cluster of two or more nodes is cut off.
- Snapshots to a bucket that are [restored every day](concepts/rehearsed-restores.md) to prove them, sealed `Backup`s, and a new cluster from one.
- Kubeconfigs that expire, a credential of its own for each component hosted beside a cluster, and sign-in through OIDC.
- [Rotation](guides/rotate-credentials.md) of the client CA, the cluster CA and the ServiceAccount key.
- Audit logs, [limits on Events and Pod Security defaults](guides/admission.md), workload identity for clouds, metrics, alerts and dashboards.
- A [Cluster API provider](https://github.com/lodia-io/cluster-api-provider-lodia), in a repository of its own.

## Next

In no promised order:

- **Hibernation:** a cluster that sleeps on a schedule and keeps its data.
- **The other rotations:** the encryption key, and the CAs of etcd, the front proxy and the tunnel.
- **Templates:** a new cluster from a prepared one.
- **Rewind:** a deleted namespace brought back from etcd's history.
- **A report before an upgrade of Lodia:** what it would change in each cluster.
- **A cluster that moves:** to another management cluster, or back from a backup, with its nodes still joined.

## Later

- The freeze of the API and `v1beta1`.
- Several operators that share a large fleet.

## Not planned

- Creating machines: use Cluster API, or bring your own.
- Stores other than etcd.
- A VPN between nodes and control planes, or an agent of Lodia's own on the nodes.
