# A restore is rehearsed in a Job: of a `Backup` once, of a `ControlPlane` every day

Decided 2026-12-15.

## Decision

- **A Job restores the copy of a `Backup`, or the snapshots of a `ControlPlane`.**
  Its `fetch` runs `etcdbrctl restore` with the sidecar's image, flags and credentials, and `check` starts an etcd on what came back.
- **In a `Backup` it looks for the seal,** and runs the restore's cleanup.
- **In a `ControlPlane` it looks for a mark,** a key with the Job's UID that Lodia put into its etcd.
  What the live etcd still holds from then has to be in the copy, as it was.
- **The Job is the memory of a rehearsal.**
  Its answer, *proven*, *failed* or *none*, and what it was made for are its annotations.
- **An exit code says what the copy is.**
  3 is *failed*: nothing is saved there, every try found the set and failed, or what had to come back did not.
  4 is an etcd that does not start; three are *failed* too.
  Everything else is *none*: a store that is away, a kill for memory, no node, a live etcd without the mark.
- **`BackupReady` takes two signals:** the Leases say whether snapshots arrive, and the Jobs whether they restore.
- **What failed stays `False` until a restore succeeds,** also once the store moved or its Job is gone, unless snapshots stopped arriving in between.
  Without any answer it turns `False` two days after one was due, counted from the condition, since a quota may refuse every Job.
- **A controller of its own rehearses a `ControlPlane`'s snapshots once `DatastoreReady` is True:** nothing that a tenant needs may wait for what dials its etcd.
- **A Job is created suspended,** and resumed under one fence while fewer than `fleet.maxConcurrentRestoreRehearsals` run.
  Those of `ControlPlane`s leave the last place to `Backup`s.

## Why

- The exit code of `etcdbrctl restore` proves nothing.
  It is 0 without a full snapshot ([restore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/cmd/restore.go#L33-L45)), and 1 for a broken set and for an unreachable store.
  `fetch` tells them apart by the line it writes once the store has listed the set ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/restorer/restorer.go#L190)).
- A `False` without a cause makes people ignore the next one.
  So whatever else explains what `check` saw makes it *none*: an etcd that lost its volume after the mark has no mark either.
- **Time says when the store has to hold the mark:** three periods of the deltas, a minute at least.
  Without deltas: an hour after the next scheduled full snapshot.
  The operator's clock and the node's differ, so no Lease's time tells it.
- **The Leases' holders only put it off, an hour at most:** while both are below the mark's revision, no snapshot holds the mark.
  A long full snapshot does that: the sidecar watches nothing meanwhile ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/snapshotter/snapshotter.go#L307-L400)), and then renews the delta Lease with nothing saved ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/snapshotter/snapshotter.go#L689-L699)).
- **No Job is resumed while snapshots are late:** a sidecar away for a moment would fail a good backup.

## Rejected

- **etcd-druid's `BackupReady`:** it says that the Leases are renewed ([check_backup_ready.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/health/condition/check_backup_ready.go#L34-L125)), never that a snapshot restores, and is `Unknown` without deltas.
- **The Leases' holders as the only sign of a saved mark:** an etcd that lost its volume can be at a lower revision ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/health/heartbeat/heartbeat.go#L203-L216)).
- **The answer in a status:** a crash before that write loses it.
- **The compaction Job as the rehearsal:** it starts only after [a million changes](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/config/v1alpha1/defaults.go#L130-L131), and writes to the bucket.
- **A snapshot after each failure:** each pushes an older one out of the bucket.

## Consequences

- For an hour at most a pod holds the store's credentials, and a copy of the data on the node's disk.
  It asks for the database's size, and uses twice that.
  A `ControlPlane`'s also holds a client certificate of its etcd, never the CA's key.
- The mark stays in the etcd, under `/lodia.io/`, where Kubernetes keeps nothing.
- A new delta period or schedule can turn `BackupReady` to `BackupFailed` until the members have rolled.
- A compaction beside a `Backup` fails it (`todo.md`).
- [What it cannot find](../concepts/rehearsed-restores.md#what-it-cannot-find) is on its page.

## Code

- `internal/rehearsal` — the Job and its answers: `TestCheckHoldsTheLiveEtcdAgainstTheCopyByTheMarksRevision`, `TestTheJobIsPinned`.
- `internal/controller/datastore/cycle.go` — a `ControlPlane`'s controller: `TestWhatIsKnownOfTheSnapshots`, `TestWhenTheNextRehearsalStarts`.
- `internal/controller/datastore/backup.go` — a `Backup`'s: `TestABackupIsSealedCopiedAndRestoredByAJob`.
- `internal/etcddruid/sidecar.go`, `saved.go` — the sidecar's flags, and what it last saved.
