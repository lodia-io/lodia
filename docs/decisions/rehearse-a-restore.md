# A `Backup` is Ready once a Job has restored it

Decided 2026-12-15.

## Decision

- **A Job restores a `Backup`'s copy in a pod, looks for the seal in it, and runs the restore's own cleanup on it within its bound.**
  Then the `Backup` is `Ready` and rehearsed.
- **The Job is the whole memory of a rehearsal.**
  Its answer is written on it as annotations, once, read from the Job and its pods: *proven*, *failed* or *none*.
  Nothing goes into the `Backup`'s status but `Ready`.
- **Three containers, and one program of Lodia's in two of them.**
  `install` copies the operator's binary into the pod.
  `fetch` runs it in the sidecar's image around `etcdbrctl restore`, with the sidecar's flags, variables and credentials, and tries for ten minutes.
  `check` runs it in etcd's image, with the copy's etcd as its child.
- **An exit code says what the copy is.**
  3 ends the Job as *failed*: nothing is saved there, every try found the set and failed, the seal did not come back, or the cleanup would be refused.
  4 is an etcd that does not start; three of them are *failed* too.
  Everything else is *none*: a store that is away, a kill for memory, no node.
- **A Job runs only in a free place.**
  It is created suspended, and resumed while fewer than `fleet.maxConcurrentRestoreRehearsals` run without an answer, under one fence.
  `0` turns rehearsals off.
  It is apart from `fleet.maxConcurrentRehearsals`, which a person sets to 0 to get one upgrade past its rehearsal.
- **A `Backup` ends a day after its start.**
  Without a copy it is `Failed`.
  With one it is `Ready`, and says why it was not rehearsed: rehearsals off, its source gone or moved, or no answer.
- **A `Backup` starts once every ready member saves where its `Etcd` names, and its API servers run its target's minor.**
  The seal and the task of a full snapshot are written in one pass, and the copy waits for that task to succeed.

## Why

- `etcdbrctl restore` ends with 0 and restores nothing where no full snapshot is ([restore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/cmd/restore.go#L33-L45)).
  It also ends alike for a broken set and a store that is away.
  `fetch` tells them apart by the line it writes once the store has listed the set ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/restorer/restorer.go#L144)).
- A kill for memory and a node's own shortage read the same, so neither says that a copy is broken.
- A `Backup` could be `Ready` and empty: the old leader of three members still saved to the old place after a move, and the copy read the new one.
- The holder of the full snapshot Lease can be of an earlier life of the etcd, while a task that succeeded took a snapshot after it was asked for ([httpAPI.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/server/httpAPI.go#L303-L315)).
- A copy whose source moved on to the next minor may hold that minor's data, which the recorded version cannot read.
- The Job's pods carry the rehearsal's component label, which etcd's NetworkPolicy admits, and `lodia.io/rehearsal: restore`, which a policy of their own selects.

## Rejected

- **The answer in a status:** a crash between the Job and the status would lose it, and the pods go with their node.
- **A bare `etcdbrctl` as the Job's command:** its exit code proves nothing by itself.
- **The compaction Job as the rehearsal:** it starts only after a million changes, and it writes to the bucket.
- **A `Backup` that tries for good:** one that cannot be rehearsed would hold an upgrade without end.
- **A snapshot after each failure:** each pushes an older one out of the bucket, and what failed is worth a look.

## Consequences

- A rehearsal holds the store's credentials, and on the node's disk a copy of the tenant's data, for an hour at most.
- A `Backup` costs a pod that asks the node's disk for as much as the sampled database, and uses twice that.
- "Not rehearsed" is `Ready`: a person who needs more starts a `ControlPlane` from it.
- A compaction beside a `Backup` now fails it, where it left it `Ready` without its seal (`todo.md`).

## Code

- `internal/rehearsal` — the program, the Job, the places and the answers.
  `TestCheckHoldsTheLiveEtcdAgainstTheCopyByTheMarksRevision` and `TestTheJobIsPinned` hold them.
- `internal/controller/datastore/backup.go` — the steps of a `Backup`, held by `TestABackupIsSealedCopiedAndRestoredByAJob`.
- `internal/etcddruid/sidecar.go` — what the sidecar runs with, and where the members save.
