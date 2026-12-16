# A restore is rehearsed in a Job: of a `Backup` once, of a `ControlPlane` every day

Decided 2026-12-15.

## Decision

- **A Job restores the copy of a `Backup`, or the snapshots of a `ControlPlane`.**
  In its pod `fetch` runs `etcdbrctl restore` with the sidecar's image, flags and credentials, and `check` starts an etcd on what came back.
- **In a `Backup` it looks for the seal,** and runs the restore's own cleanup.
- **In a `ControlPlane` it looks for a mark,** one key that Lodia put into its etcd before, with the Job's UID.
  What the live etcd still holds from then has to be in the copy, as it was.
- **The Job is the whole memory of a rehearsal.**
  Its answer, *proven*, *failed* or *none*, and what it was made for are annotations on it.
- **An exit code says what the copy is.**
  3 is *failed*: nothing is saved there, every try found the set and failed, or what had to come back did not.
  4 is an etcd that does not start; three of them are *failed* too.
  Everything else is *none*: a store that is away, a kill for memory, no node, a live etcd without the mark.
- **`BackupReady` takes two signals:** the snapshot Leases say whether snapshots arrive, and the Jobs whether they restore.
- **What failed stays `False` until a restore succeeds,** also once its Job is deleted or the store moved.
  Without any answer it turns `False` two days after one was due.
- **A Job runs only in a free place.**
  It is created suspended, and resumed while fewer than `fleet.maxConcurrentRestoreRehearsals` run, under one fence.
  Those of `ControlPlane`s leave the last place to `Backup`s.

## Why

- The exit code of `etcdbrctl restore` proves nothing.
  It ends with 0 and restores nothing where no full snapshot is ([restore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/cmd/restore.go#L33-L45)).
  And it ends alike for a broken set and a store that is away.
  `fetch` tells them apart by the line it writes once the store has listed the set ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/restorer/restorer.go#L144)).
- A `False` without a cause makes people ignore the next one.
  So whatever else explains what `check` saw makes it *none*: an etcd that lost its volume after the mark has no mark either.
- **Time alone says when the store has to hold the mark:** three periods of the deltas, a minute at least.
  Without deltas it is an hour after the next full snapshot by schedule.
  The operator's clock and the node's differ, so a Lease's time does not tell it.
- **No Job is resumed while snapshots are late.**
  Else a sidecar that was away for a moment turns a good backup into a failed one.
- The wait for an answer counts from the condition, since a quota may refuse every Job.

## Rejected

- **etcd-druid's `BackupReady`:** it says that the Leases are renewed ([check_backup_ready.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/health/condition/check_backup_ready.go#L34-L125)), never that a snapshot restores, and is `Unknown` without deltas.
- **The Leases' holders as the sign that the mark is saved:** a revision of an etcd that lost its volume can be lower than theirs ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/health/heartbeat/heartbeat.go#L203-L216)).
- **The answer in a status:** a crash before that is written would lose it.
- **The compaction Job as the rehearsal:** it starts only after a million changes, and it writes to the bucket.
- **A snapshot after each failure:** each pushes an older one out of the bucket, and what failed is worth a look.

## Consequences

- A rehearsal holds the store's credentials, and on the node's disk a copy of the data, for an hour at most.
  A `ControlPlane`'s also holds a client certificate of its etcd, never the CA's key.
- It costs a pod that asks the node's disk for as much as the sampled database, and uses twice that.
- The mark stays in the etcd, under `/lodia.io/`, where Kubernetes keeps nothing.
- A compaction beside a `Backup` fails it (`todo.md`).
- [What it cannot find](../concepts/rehearsed-restores.md#what-it-cannot-find) is on its page.

## Code

- `internal/rehearsal` — the program, the Job, the places and the answers.
  `TestCheckHoldsTheLiveEtcdAgainstTheCopyByTheMarksRevision` and `TestTheJobIsPinned` hold them.
- `internal/controller/datastore/cycle.go` — the cycle of a `ControlPlane` and `BackupReady`, held by `TestWhatIsKnownOfTheSnapshots` and `TestWhenTheNextRehearsalStarts`.
- `internal/controller/datastore/backup.go` — the steps of a `Backup`, held by `TestABackupIsSealedCopiedAndRestoredByAJob`.
- `internal/etcddruid/sidecar.go`, `saved.go` — what the sidecar runs with, and when it last saved.
