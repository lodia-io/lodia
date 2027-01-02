---
description: "The values of Lodia's Helm chart, with their defaults and what each one changes."
---

# Configuration

The values of the chart `lodia`.
A value that makes no sense stops the operator, and its log names it.
So does a misspelt name of a controller, or one under `network` or `defaults.resources`.
Any other misspelt name is ignored without a word.

A change of `fleet` or `health` takes effect at once.
One of `network`, `defaults` or `discovery.url` reaches each cluster in its [maintenance window](../guides/upgrade-kubernetes.md#maintenance-windows).

## Images and CRDs

| Value | Default | Meaning |
|---|---|---|
| `image`, `signerImage`, `execImage`, `etcdHelperImage` | the release's own, by digest | `repository`, `tag` and `digest`; a digest wins over a tag |
| `crds.enabled` | `true` | install and update Lodia's CRDs; they stay when the chart goes |

## etcd-druid

The chart brings etcd-druid with it.

| Value | Default | Meaning |
|---|---|---|
| `etcdDruid.enabled` | `true` | `false` if you run etcd-druid already |
| `etcdDruidNamespace` | | the namespace of your own etcd-druid |
| `etcdDruidVersion` | | its image tag, with the digest if it has one |
| `etcdDruidDeployment` | | its Deployment |

Your own etcd-druid has to run with leader election and without `enableEtcdSpecAutoReconcile`, or its upgrade restarts every etcd at once.
Its pods need the label `gardener.cloud/role: etcd-druid`.
Run the version that the chart brings: Lodia is tested with that one.

## Clusters

| Value | Default | Meaning |
|---|---|---|
| `fleet.maxConcurrentRollouts` | `5` | how many clusters Lodia updates at once |
| `fleet.maxConcurrentRehearsals` | `5` | how many [rehearsals](../concepts/rehearsed-upgrades.md) run at once; `0` turns them off |
| `fleet.maxConcurrentRestoreRehearsals` | `5` | how many [trial restores](../concepts/rehearsed-restores.md) of clusters and `Backup`s run at once; `0` turns them off |
| `health.period` | `5s` | how often Lodia checks each cluster |
| `health.failureThreshold` | `3` | how many checks have to fail before a cluster is not `Reachable` |
| `health.silentAfter` | `20s` | when a node counts as [silent](../concepts/silent-nodes.md) |
| `health.nodeLeaseFailureFraction` | `0.6` | the share of silent nodes that makes Lodia stop the controller manager |
| `health.releaseAfter` | `2m` | how long the nodes have to be back before it goes on |
| `health.maxNodes` | `5000` | in a larger cluster Lodia does not count the nodes: it never stops the controller manager, and minor upgrades wait |
| `controllers.<name>.concurrentSyncs` | `10`; `20` for `controlPlane`, `100` for `health` and `healthNodes` | how many clusters a controller works on at once |

## Network

| Value | Default | Meaning |
|---|---|---|
| `network.dnsPorts` | `[53]` | the ports of the management cluster's DNS pods |
| `network.managementAPIPorts` | `[443, 6443]` | the ports of the management cluster's API |
| `network.storeEgress` | `[]` | where etcd's pods, and the Jobs that copy and restore their snapshots, may go besides public addresses |
| `network.apiServerEgress` | `[]` | where API servers may go besides public addresses |
| `network.blockCIDRs` | `[]` | addresses that are taken out of the public ones, such as your nodes' own |

[Prepare a namespace](../operate/namespaces.md#what-the-pods-may-reach) has examples.

## Memory and CPU

`defaults.resources.<container>` holds the requests and limits of every container of a control plane.
What you leave out keeps its default, and `null` takes a container's limits away.
A `ControlPlane` and a `DatastoreClass` can [set their own](../guides/components.md#memory-and-cpu).

The containers are `kube-apiserver`, `kube-controller-manager`, `kube-scheduler`, `konnectivity-server`, `konnectivity-gate`, `lodia-signer`, `tunnel`, `audit`, `etcd` and `etcd-backup-restore`.
The init containers `install`, of the API server and the scheduler, and `wait-secrets`, of the controller manager, always request 10m and 16Mi, with a limit of 128Mi.
An API server whose konnectivity is older than v0.37.3 has a `wait-secrets`, too.
That adds nothing to the default requests of their pods.
Behind a Gateway the limit of `tunnel` also sets how many connections to its hostname each API server takes, strangers' included: 1,600 with the default 1Gi, and 3,200 with 2Gi.
Once it has them all, the log of `tunnel` says `sessions at their cap`.
If their clients stop reading, they fill a part of the memory of `kube-apiserver`: up to 1.2 GiB of its 8Gi with 1,600 connections, and 2.4 GiB with 3,200.
With `tunnel`'s own, 1,600 then hold up to 1.7 GiB of what [all TCP sockets of a node share](https://github.com/torvalds/linux/blob/v6.17/Documentation/networking/ip-sysctl.rst#L606-L618).
By default that is 9.4% of the node's memory, and once it is full, the connections of every pod there suffer.
On a node with less than 32 GiB for each such API server, raise `net.ipv4.tcp_mem`, which counts pages.

A CPU limit is refused, since it would slow the component down for nothing.

## The operator itself

| Value | Default | Meaning |
|---|---|---|
| `resources`, `goMemLimit` | for 100 clusters | change both together [for more clusters](../operate/sizing.md#lodia-itself) |
| `nodeSelector`, `affinity`, `tolerations` | | where Lodia's pods run; etcd-druid's are under `etcdDruid` |
| `logLevel` | `info` | how much Lodia writes into its log: `error`, `info` or `debug`, which adds each failed check of a cluster |

There is no setting for a registry mirror or a pull secret.
Kubernetes' images come from `registry.k8s.io`, Lodia's from `ghcr.io`, and etcd's from `europe-docker.pkg.dev` and, for a rehearsal, `gcr.io`.
Mirror them in the container runtime of your nodes.

## Metrics and discovery

| Value | Default | Meaning |
|---|---|---|
| `metrics.*` | off | [Monitor](../operate/monitor.md) |
| `discovery.url` | | the public address for [workload identity](../guides/workload-identity.md) |
| `discovery.namespace` | `lodia-discovery` | where its server runs |
| `discovery.*` | | labels, annotations, resources and placement of that server |
