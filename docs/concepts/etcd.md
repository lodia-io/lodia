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

Lodia does, and what runs is the image that the etcd project publishes.
Lodia makes the pods, replaces them when their settings change, renews the certificates, writes the network policies, frees a full etcd, and cleans up after a deleted cluster.
It begins an empty etcd only for a new cluster: where a disk has lost its data, it waits for you.

How an etcd looks is written once, in a `DatastoreClass` that many clusters share: the disk, the quota, the snapshots.

## When a member is lost

| | One member | Three members |
|---|---|---|
| It restarts | the API is down for a short while | a few requests may fail |
| Its node is lost | the API is down until the node is back, or you [let its pods go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost) | some requests fail for up to a minute, or three minutes if an API server ran there, too |
| It loses its disk | the API is down until you [bring back a copy of the disk, or begin empty](../runbooks/etcd-quorum.md#3-if-its-disk-is-lost) | the other two fill it again, and nothing is lost |
| Two members are gone | | nothing can be written until [you bring the quorum back](../runbooks/etcd-quorum.md) |

Without a [bucket for backups](../install/backups.md), the disk of a single member holds the only copy of its cluster.

## Space

An etcd holds 4 GiB unless its class says otherwise.
At the quota it takes only reads and deletes.
Lodia then frees what is no longer in use, and the cluster goes on within a few minutes.
Only when all of it is in use, [somebody has to make room](../runbooks/etcd-full.md), and an alert warns at 80%.
The disk has to be at least three times the quota, and 4 GiB more.
