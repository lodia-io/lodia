---
description: "Every alert of Lodia: what it means for the cluster, how urgent it is, and what to do first."
---

# Alerts

`metrics.rules.enabled` turns on 23 alerts for prometheus-operator.

**Critical**: a cluster's API, etcd, the link to its nodes or Lodia is down, or a key is lost.
**Warning** can wait until morning.
An alert outlives its cause by four minutes.
A paused cluster raises almost none.

## Lodia

### LodiaOperatorDown

Critical, after 5 minutes.
No copy of Lodia leads.
Clusters keep running, but nothing is renewed, upgraded or repaired.
Look at the pods in `lodia-system`; if they are fine, Prometheus cannot reach them.
Meanwhile, [sign kubeconfigs yourself](../runbooks/ca-key.md#when-the-operator-is-down).

### LodiaReconcileErrors

Warning, after 15 minutes.
More than 5% of one controller's passes fail.
Lodia's log says why: search for `"controller":"<name>"`.

### LodiaCacheBehind

Critical, after 5 minutes.
Lodia sees its changes too late, or cannot list its objects at start, so clusters wait.
Its log names the kind: search for `the cache has been behind` or `"error":"list`.
Delete the pod that logs it: the other has its own watches.
If the error stays, look at the management cluster's API server.

### LodiaHealthSamplingLate

Warning.
Lodia checks the nodes too late to [tell a broken link from dead machines](../concepts/silent-nodes.md).
Look at its pods' CPU and log.

## A cluster

### LodiaControlPlaneNotReady

Critical, after 10 minutes.
The message of `Ready` names [the part that fails](../reference/conditions.md).

### LodiaControllerManagerHeld

Critical, after 15 minutes.
Most nodes are silent.
See [Nodes are cut off](../runbooks/nodes-cut-off.md).

### LodiaControllerManagerHoldBlocked

Critical, after a minute.
Most nodes are silent, and Lodia cannot stop the controller manager, so Kubernetes may evict their pods.
Mend the link first; the message of `ControllerManagerHeld` says what blocks the hold.

### LodiaRedundancyLost

Warning, after 15 minutes.
A component lacks copies, and one more loss is an outage.
[Look at its pods](troubleshooting.md#a-pod-does-not-start).

### LodiaControlPlaneDeletionStuck

Warning, after 30 minutes.
A deletion [waits for the step](../guides/delete.md#when-the-deletion-hangs) that `Ready` names.

## etcd and backups

### LodiaEtcdNoLeader

Critical, after a minute.
etcd has no leader, so the cluster's API cannot write.
See [etcd lost its quorum](../runbooks/etcd-quorum.md).

### LodiaEtcdSpaceNearQuota

Warning, after 15 minutes.
More than 80% of etcd's quota is in use, or was ten minutes ago.
[Find what fills it](../runbooks/etcd-full.md) before the API refuses changes.

### LodiaEtcdMemberRestored

Warning, for a day.
etcd lost its data and came back without the writes since the last snapshot: tell the cluster's owner.

### LodiaEtcdMemberStartedEmpty

Critical, for a day.
etcd lost its data and, without a snapshot, started empty.
If the cluster has a `Backup`, [replace it](../guides/replace.md).

### LodiaBackupNotReady

Warning, after 30 minutes.
`BackupReady` says whether snapshots stopped arriving or do not [restore](../concepts/rehearsed-restores.md):

- `BackupFailed`: no new ones arrive; the message names the log with the reason.
  A single etcd that restarts meanwhile may stay down.
- `RehearsalFailed`, and a Job failed: create a [`Backup`](../guides/backup.md), which takes a full snapshot.
  Delete the Job that `BackupReady` then names, and the next trial starts at once.
- `RehearsalFailed`, and none worked for days: mend what the message names.

`BackupReady` is true again some 20 minutes after the next trial starts, or after the next daily snapshot with `deltaSnapshotPeriodSeconds: 0`.

## Upgrades and maintenance

### LodiaUpgradeFailed

Warning, at once.
`Progressing` says what stopped or is refused.
See [the runbook](../runbooks/stuck-upgrade.md) or, after an edit, [A pod does not start](troubleshooting.md#a-pod-does-not-start).

### LodiaUpgradeStalled

Warning, after 2 hours.
An upgrade has neither finished nor failed.
See [An upgrade is stuck](../runbooks/stuck-upgrade.md).

### LodiaRolloutStuck

Warning, after an hour.
A change does not finish rolling out.
Look at [its new pods' events](troubleshooting.md#a-pod-does-not-start).

### LodiaMaintenanceSlotHeldLong

Warning, after an hour.
One cluster's long update keeps others waiting, and `Progressing` says why.

### LodiaMaintenanceHalted

Warning, after 15 minutes.
Failed or paused clusters hold every maintenance slot, so Lodia updates no other.
Find and [mend them](../runbooks/stuck-upgrade.md):

```sh
kubectl get controlplanes -A -o jsonpath=\
'{range .items[?(@.status.maintenance.slotAcquireTime)]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}'
```

### LodiaKubernetesEndOfSupport

Warning, from 30 days before the date.
The cluster's Kubernetes goes out of support.
[Upgrade it](../guides/upgrade-kubernetes.md).

## Certificates

### LodiaCertificateExpiring

Warning, 14 days before the date.
Lodia has not renewed a certificate, or a member of etcd has not taken the new one.
The cluster is paused, or the message of `CertificatesReady` or `DatastoreReady` says why.

### LodiaRotationStalled

Warning, after 3 hours.
`Preparing` or `Completing`: keep the object and [read its message](../guides/rotate-credentials.md#if-a-rotation-does-not-end).
Otherwise delete it, and create another if the cluster exists.

### LodiaRotationCutsNodesOff

Warning, 3 days before.
A rotation then cuts off each node with the old [CA](../guides/rotate-cluster-ca.md#which-nodes-still-trust-the-old-ca) or [certificate](../guides/rotate-kubelet-signer.md#which-nodes-still-have-the-old-certificate).
If none is left, and with `ClusterCA` no old kubeconfig, lower its `gracePeriodSeconds` to 1.
With `KubeletSigner` and a [`cluster-signing-duration`](kubelet-certificates.md) below the grace, do nothing: each node renews in time.
