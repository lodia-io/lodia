---
description: "Why each hosted cluster has an etcd of its own instead of a shared one, and what happens when a member or its disk is lost."
---

# An etcd per cluster

Every cluster has an etcd of its own, in the cluster's namespace.
It has one member, or three when the cluster is highly available.

## Why not one for all

A shared etcd would take fewer pods.
But it has one space quota and one leader for everyone in it:

- one cluster that fills the quota stops all the others;
- a slow disk or a lost quorum is everybody's outage;
- one mistake in a key prefix shows a tenant the Secrets of another.

With an etcd per cluster, each of these stays with the cluster that caused it.
A snapshot holds exactly one cluster, too.

## Who looks after it

Lodia runs etcd through [etcd-druid](https://gardener.github.io/etcd-druid/), the operator behind Gardener's clusters.
etcd-druid creates the members, takes the snapshots, defragments, and brings a lost member back.
Lodia adds the certificates, the network policies, the [`Backup`](../guides/backup.md) and the clean-up after a deleted cluster.

How an etcd looks is written once, in a `DatastoreClass` that many clusters share: the disk, the quota, the snapshots.

## When a member is lost

| | One member | Three members |
|---|---|---|
| It restarts | the API pauses for about 20 seconds | a few requests may fail |
| Its node is lost | the API is down until the node is back, or you [let its pods go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost), and after a long loss up to five minutes longer | some requests fail for up to a minute, or three minutes if an API server ran there, too |
| It loses its disk | it comes back from the last snapshot, and the writes of the last few minutes are lost | the other two fill it again, and nothing is lost |
| It loses its disk, and there is no bucket | the cluster starts again empty | the other two fill it again, and nothing is lost |
| Two members are gone | | nothing can be written until [you bring the quorum back](../runbooks/etcd-quorum.md) |

So give every class a [bucket for backups](../install/backups.md), and keep it within reach: a single member starts only while its bucket answers.
A member whose disk is gone for good comes back once you [delete its claim](../runbooks/etcd-quorum.md#2-bring-them-back).

## Space

An etcd holds 4 GiB unless its class says otherwise.
At the quota it takes only reads and deletes.
Lodia then frees what is no longer in use, and the cluster goes on after a few minutes.
Only when all of it is in use, [somebody has to make room](../runbooks/etcd-full.md), and an alert warns at 80%.
The disk has to be at least twice the quota.
