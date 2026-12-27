---
description: "Runbook: a Kubernetes upgrade of a hosted control plane failed or stopped half-way. Find what holds it and let it go on."
---

# An upgrade is stuck

Alerts: [`LodiaUpgradeFailed`](../operate/alerts.md#lodiaupgradefailed), [`LodiaUpgradeStalled`](../operate/alerts.md#lodiaupgradestalled).

The cluster goes on working, and the upgrade goes on by itself once its obstacle is gone.

## 1. Find the step

```sh
kubectl -n team-a get controlplane prod-eu -o jsonpath='{.status.kubernetes.upgrade}'
kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.conditions[?(@.type=="Progressing")].message}'
```

The first prints the step, the second says what went wrong.
If the first prints nothing, no upgrade is under way: mend what the second names, such as [a pod that does not start](../operate/troubleshooting.md#a-pod-does-not-start).

## 2. Mend it

### Rehearsal

The [copy](../concepts/rehearsed-upgrades.md) found something.
The message of `Rehearsed` says what.

- **A flag or a feature gate** that the new version no longer has: take it out of `spec`.
- **Objects that the new version cannot read:** delete them, or write them again in a newer version.
- **The copy could not run:** an image, a node or a memory limit.
  Lodia tries again by itself.

If the rehearsal is wrong about your cluster, set `fleet.maxConcurrentRehearsals: 0` in the chart's values.
That turns it off for every cluster, so set it back once the step is past `Backup`.

### Backup

```sh
kubectl -n team-a get backups
```

The upgrade waits for the newest one named `prod-eu-pre-upgrade-v<minor>-…`.
If it has failed, its message says why.
Mend that and delete the `Backup`: Lodia takes a new one.
While it is `Rehearsing`, a pod restores its copy to check it, and the message says what that waits for.

If the `Backup` is `Completed` and the upgrade still waits, the message of `Progressing` names something else that holds it.
If that took long, [delete the `Backup`](../guides/backup.md#delete-a-backup) before you mend it, and Lodia takes a fresh one: once it is mended, the upgrade goes on at once.
At any later step keep the `Backup`: it is the only way back.

### APIServer, ControllerManager, Scheduler

A new pod does not start.
Look at its events and its log:

```sh
kubectl -n team-a get pods -l lodia.io/control-plane=prod-eu
```

What a rehearsal cannot find shows here, such as a webhook of the cluster that refuses the new version's writes.

### Addons

An object in the cluster was refused.
The message of `AddonsApplied` names it.

## 3. If it was an update by Lodia

`MaintenanceFailed` means that the cluster did not survive a new release of Lodia or another change that you did not make.
Mend what the message names.
A newer release reaches this cluster at once.
Under `Failed` it does not: if a release came with your edit or the annotation, [annotate the cluster again](../install/upgrade.md#how-it-reaches-your-clusters).

## 4. Go back

At `Rehearsal` and `Backup` nothing has changed in the cluster yet: set `spec.version` to what `status.kubernetes.version` shows, and the upgrade ends.

At any later step Lodia does not go back to an older minor version in place.
[Replace the cluster](../guides/replace.md) with the `Backup` from before the upgrade, and the old version in `spec.version`.
Everything written since then is lost.

On the way over several minor versions, an upgrade can end at the one that it moves to: set that in `spec.version`.
