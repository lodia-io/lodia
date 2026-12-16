# Alerts

The chart ships 22 alerts for prometheus-operator.
They are off by default: turn them on with `metrics.rules.enabled`.

**Critical** means that a cluster's API, its etcd or the link to its nodes is down, or that Lodia itself is.
**Warning** can wait until the morning.
An alert goes on for four minutes after its cause is gone.
A paused cluster raises almost none of them.

## Lodia

### LodiaOperatorDown

Critical, after 5 minutes.
No copy of Lodia is leading.
Clusters keep running, but nothing is renewed, upgraded or repaired.
Look at the pods in `lodia-system`; if they are fine, Prometheus cannot reach them.

### LodiaReconcileErrors

Warning, after 15 minutes.
More than 5% of one controller's passes fail.
The reason is in Lodia's log: search for `"controller":"<name>"`.

### LodiaHealthSamplingLate

Warning.
Lodia checks the nodes too late to [tell a broken link from dead machines](../concepts/silent-nodes.md).
Look at the CPU of its pods.

## A cluster

### LodiaControlPlaneNotReady

Critical, after 10 minutes.
The cluster is not `Ready`.
The message of its `Ready` condition names the part that fails.

### LodiaControllerManagerHeld

Critical, after 15 minutes.
Most nodes are cut off from the control plane.
Their pods keep running.
See [Nodes are cut off](../runbooks/nodes-cut-off.md).

### LodiaControllerManagerHoldBlocked

Critical, after a minute.
Most nodes are silent, and Lodia cannot stop the controller manager, so Kubernetes will start to evict their pods.
Mend the link to the nodes first; the message of `ControllerManagerHeld` says what blocks the hold.

### LodiaRedundancyLost

Warning, after 15 minutes.
A cluster runs with fewer copies of a component than it should.
It still works, but one more loss is an outage.
Look at its pods and their nodes.

### LodiaControlPlaneDeletionStuck

Warning, after 30 minutes.
A deletion does not finish.
The message of `Ready` names the step it waits for, such as a bucket that refuses to delete the snapshots.

## etcd and backups

### LodiaEtcdNoLeader

Critical, after a minute.
etcd has no leader, so the cluster's API cannot write.
See [etcd lost its quorum](../runbooks/etcd-quorum.md).

### LodiaEtcdAlarm

Critical, after a minute.
etcd has refused writes to protect itself.
`NOSPACE` means that it is [full](../runbooks/etcd-full.md).
`CORRUPT` means that its data is damaged: [replace the cluster](../guides/replace.md) with a `Backup`.

### LodiaEtcdSpaceNearQuota

Warning, after 15 minutes.
etcd has used 80% of its space.
Act before it is [full](../runbooks/etcd-full.md).

### LodiaEtcdMemberRestored

Warning, for a day.
etcd lost its data and came back from the snapshots in the bucket.
The writes of the last few minutes are lost: tell the cluster's owner.

### LodiaEtcdMemberStartedEmpty

Critical, for a day.
etcd lost its data, and there was no snapshot to come back from.
The cluster has started again from nothing.
If it has a `Backup`, [replace it](../guides/replace.md).

### LodiaBackupNotReady

Warning, after 30 minutes.
The cluster has no snapshots that are known to [restore](../concepts/rehearsed-restores.md).
Its condition `BackupReady` says why:

- `BackupFailed`: none arrive, for the reason in the log that the message names.
- `RehearsalFailed`: the last trial restore failed, or none worked for two days.
  Create a [`Backup`](../guides/backup.md), which takes a full snapshot, then delete the Job that the message names: a new trial starts.

## Upgrades and maintenance

### LodiaUpgradeFailed

Warning, at once.
An upgrade or another change has stopped.
The message of `Progressing` says why.
See [An upgrade is stuck](../runbooks/stuck-upgrade.md).

### LodiaUpgradeStalled

Warning, after 2 hours.
An upgrade has neither finished nor failed.
See [An upgrade is stuck](../runbooks/stuck-upgrade.md).

### LodiaRolloutStuck

Warning, after an hour.
A change does not finish rolling out, most likely because a new pod does not become ready.
Look at its events.

### LodiaMaintenanceSlotHeldLong

Warning, after an hour.
One cluster takes too long to update and keeps others waiting.
The message of `Progressing` says what it waits for.

### LodiaMaintenanceHalted

Warning, after 15 minutes.
Failed or paused clusters hold every maintenance slot, so Lodia updates no other cluster.
Find them and mend them one by one, as in [An upgrade is stuck](../runbooks/stuck-upgrade.md):

```sh
kubectl get controlplanes -A -o jsonpath=\
'{range .items[?(@.status.maintenance.slotAcquireTime)]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}'
```

### LodiaKubernetesEndOfSupport

Warning, from 30 days before the date.
The cluster's Kubernetes version goes out of support.
[Upgrade it](../guides/upgrade-kubernetes.md).

## Certificates

### LodiaCertificateExpiring

Warning, 14 days before the date.
Lodia has not renewed a certificate.
The cluster is paused, the message of `CertificatesReady` says why, or a CA ends, which `CAValidityAcceptable` names.

### LodiaCAExpiring

Warning, in the last year of a CA.
Replace the client CA as in [Rotate credentials](../guides/rotate-credentials.md).
The others have no rotation yet: [put a new one in by hand](../runbooks/ca-key.md#without-a-copy).
