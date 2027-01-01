---
description: "How much CPU, memory and disk a hosted control plane with its etcd needs, and how many fit on a management cluster."
---

# Size the management cluster

| One cluster | Single | Highly available |
|---|---|---|
| Pods | 4 | 9, on three nodes or more |
| CPU requests | 300m | 700m |
| Memory requests | 656 MiB | 1,568 MiB |
| Volumes | 1 | 3 |

An idle single cluster really uses about 60m of CPU and 330 MiB of memory.
Under Kubernetes' whole conformance suite it takes up to 750 MiB.

Two options add to every API server pod:

- a Gateway endpoint: 10m of CPU and 32 MiB;
- the [audit log](../guides/audit.md): 20m, 16 MiB and 3 GiB of the node's disk.

## What runs out first

Memory is rarely the limit.
A node holds as many single clusters as the smallest of these allows:

- **Pods.** The kubelet runs 110 pods by default, so 27 clusters.
- **Volumes.** Every etcd member takes one, and a cloud machine attaches only so many.
- **CPU requests.** Four vCPUs hold about 13 clusters.
- **inotify instances.** A cluster takes 11 to 14, and by default a node has 128 for each user, so about ten clusters.
  Clusters past that still run, but may take up a new certificate a minute late.
  Set `fs.inotify.max_user_instances` to 8192, as the images of EKS and Cluster API do.

| Node | Pods | Clusters by pods | Clusters by volumes |
|---|---:|---:|---:|
| EKS `m7i.xlarge` | 58 | 14 | 31 |
| EKS `m7i.4xlarge`, managed node group | 110 | 27 | 31 |
| GKE `n2-standard-4` | 110 | 27 | 127 |
| GKE `n4-standard-4` | 110 | 27 | 15 |
| AKS `Standard_D4s_v5`, CNI Overlay | 250 | 62 | 8 |

Take one cluster off for every four pods that the node runs itself.
The nodes' pod address range has to be as large as their pod limit.

For highly available clusters, divide the pods of all nodes by 9 and their volumes by 3.

## Leave room

- **A rolling change** runs the new pods beside the old ones, so a cluster takes up to twice its pods for a few minutes, etcd aside.
  Lodia rolls at most five clusters at a time on its own; an owner's edit and a [credential rotation](../guides/rotate-yearly.md#from-git-and-for-many-clusters) roll at once.
- **A minor upgrade** runs one more pod for about a minute: 160m of CPU, 400 MiB, and up to twice etcd's quota on the node's disk.
- **A [trial restore](../concepts/rehearsed-restores.md)** runs one more pod for a few minutes, once a day for each cluster and once for each `Backup`.
  It has the larger of the requests of etcd and its `backup-restore`, and needs twice the database on the node's disk.
  `fleet.maxConcurrentRestoreRehearsals` of them run at a time, five by default, and one place stays free for a `Backup`.
  At five minutes each, the other four serve about 1,100 clusters a day.
- **etcd's compaction** is a job that requests 600m and 3 GiB for up to three hours.
  It starts after a million changes since the last full snapshot.

## Disks for etcd

etcd waits for every write to reach the disk, so give it [a fast one](https://etcd.io/docs/v3.5/op-guide/hardware/#disks).
A local disk is the fastest, but it ties the member to its node: when that node is gone, so is the member.

## Lodia itself

The chart's defaults fit about 100 clusters.

| Clusters | CPU request | Memory request | Memory limit | `goMemLimit` |
|---|---|---|---|---|
| 100 | 300m | 512Mi | 10Gi | 9GiB |
| 300 | 750m | 1Gi | 11Gi | 10GiB |
| 1,000 | 3 | 2.5Gi | 12Gi | 11GiB |

1,000 clusters is the most that was measured, and they were synthetic.
If you raise `controllers.<name>.concurrentSyncs`, raise the memory limit by 30 MiB for each worker.
Do not lower the 100 of `healthNodes`: clusters that hang would hold up the checks of the others.
