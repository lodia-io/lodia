---
search_title: "Test a Kubernetes upgrade on a copy of etcd first"
description: "How Lodia tries a Kubernetes minor upgrade on a copy of the cluster's etcd first, and what such a rehearsal cannot find."
---

# Rehearsed upgrades

A new minor version of Kubernetes can drop a feature gate, a flag or an old API that your cluster still uses.
Then the new API server does not start, and the upgrade hangs half-way.

Lodia finds out first, on a copy:

1. It takes a fresh snapshot of the cluster's etcd.
2. It starts one pod beside the cluster: that data, under the API server of the next version, with your flags and gates.
3. It lists every kind of object through the copy.
   What the cluster can list, the copy has to list too.
4. It deletes the copy.

That takes about a minute and writes nothing into your cluster.
Only then does Lodia take a `Backup` and [upgrade](../guides/upgrade-kubernetes.md).

## When the copy fails

Your cluster stays on its version, untouched, and the `Rehearsed` condition says what was wrong:

| Reason | What happened | What to do |
|---|---|---|
| `APIServerFailed` | the new API server does not start; the message quotes its error | remove the flag or the gate from `spec` |
| `ListFailed` | the new version cannot read some objects; the message names them | delete them, or write them again in a newer version |
| `CopyFailed` | the copy could not run: an image, a node or the snapshot | mend what the message names |

A change of `spec` is rehearsed at once.
Otherwise Lodia tries again by itself every 10 to 20 minutes.
To give the upgrade up, [go back](../guides/upgrade-kubernetes.md#go-back).

## What the copy cannot find

- A webhook of yours that refuses what the new version writes when it starts: the copy reaches no webhook.
- A workload or an add-on that uses an API the new version no longer serves.
- A backup that does not restore: that has [a rehearsal of its own](rehearsed-restores.md).
- Objects that the copy does not list: those of an aggregated API, and of a CRD that a webhook converts.
  The message of `Rehearsed` names them.

## Turn it off

`fleet.maxConcurrentRehearsals: 0` in the [chart's values](../reference/configuration.md) turns rehearsals off for all clusters.
