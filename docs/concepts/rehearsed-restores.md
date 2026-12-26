---
search_title: "Test etcd backups with a restore every day"
description: "How Lodia proves etcd backups: it restores every cluster's snapshots once a day and compares the copy with the original."
---

# Rehearsed restores

Snapshots that arrive can still fail on the day you need them.
So Lodia restores those of every cluster once a day and looks at what came back:

1. It writes a mark into the cluster's etcd: one small key, beside everything that Kubernetes keeps there.
2. It waits until the [snapshots in the bucket](../install/backups.md) have to hold the mark, a quarter of an hour by default.
3. It starts one pod beside the cluster, which restores them and starts an etcd on them, as a lost disk would.
4. It looks for the mark in that copy, and compares the copy with the cluster's own etcd.
   Everything that the cluster still has from the time of the mark has to be there, unchanged.

That takes a few minutes, and the mark is all that changes in your cluster.
The copy goes with its pod.

## What it tells you

The `BackupReady` condition has the result, and its message names the Job and what it found:

| `BackupReady` | What it means |
|---|---|
| `True` | the last trial worked, and snapshots go on arriving |
| `Unknown` | no trial has ended yet, which is normal for half an hour, or for a day with `deltaSnapshotPeriodSeconds: 0` |
| `False`, `BackupFailed` | no fresh snapshot arrives |
| `False`, `RehearsalFailed` | the last trial failed, or none has worked for two days after one was due |

After a failed trial it stays `False` until one works.
Lodia starts another an hour later, and again after each that fails.
The alert [`LodiaBackupNotReady`](../operate/alerts.md#lodiabackupnotready) says what you can do meanwhile.

A trial that could not finish, because a node or the bucket was away, says nothing about the snapshots.
The last result stands, and the next trial starts an hour later.

A [`Backup`](../guides/backup.md) gets a trial of its own before it is `Ready`.

## What it cannot find

- **What was written after the mark.**
  A restore loses the last few minutes, as it would in earnest.
- **A lost deletion, or a lost change of something that has changed again since.**
  The copy is compared with what the cluster holds now, and neither can be seen there.
- **An older snapshot that is broken.**
  Only the newest full one is restored, with the changes after it.
- **A lost encryption key.**
  Secrets are compared as they lie in etcd, encrypted: [keep the key](../operate/ca-keys.md) yourself.
- **A mistake in the cluster.**
  What somebody deleted is missing from the copy, too.
- **A bucket that is lost later.**

## What it costs

One more pod for a few minutes a day, with [room on its node's disk](../operate/sizing.md#leave-room), and one download of the newest snapshots from the bucket.
While it runs, the pod holds the [bucket's credentials and a certificate of etcd](security.md).

## Turn it off

`fleet.maxConcurrentRestoreRehearsals: 0` in the [chart's values](../reference/configuration.md) turns the trials off for all clusters, and for every `Backup`.
Then `BackupReady` says only whether snapshots arrive.
