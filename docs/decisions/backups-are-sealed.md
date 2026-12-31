# A `Backup` is sealed by a key in its source's etcd

Decided 2026-10-27.

## Decision

- **Lodia writes a key with the `Backup`'s UID into the source's etcd, asks for a full snapshot in the same pass, and copies once that has succeeded.**
  Its [rehearsal](rehearse-a-restore.md) and a restore require that key in the etcd that comes back.
- **A `Backup` starts once every ready member saves where its `Etcd` names, and its API servers run its target's minor.**
- **It ends a day after that at the latest:** `Failed` without a copy, and with one `Ready`, with the reason why it was not rehearsed.
- **The copy is the newest full snapshot with the deltas after it,** under a prefix of the `Backup`'s own, where nothing else ever writes.
- **The encryption key never goes into the bucket.**
  It stays beside the `Backup` as the Secret `<backup>.encryption-config`, with every key that encrypted anything in the copy, since [none ever leaves its file](no-encryption-key-ever-leaves.md).
  The builder puts them behind a new key of the restored `ControlPlane`.
- **A `Backup` is held for those that restore from it.**
  Each `ControlPlane` registers on it before the copy is marked as going, or is refused.
- **On S3 its copy goes with it,** unless `lodia.io/keep-snapshots` says otherwise ([Back up a cluster](../guides/backup.md#delete-a-backup)).

## Why

- A revision shows only that some etcd has no gap up to it.
  The key shows that this is the `Backup`'s own source, and that the copy reached it.
- A finished snapshot task names no revision ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/etcdopstask.go#L137-L161)).
  One asked for after the seal and that succeeded took a snapshot after it ([httpAPI.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/server/httpAPI.go#L303-L315)).
  The snapshot Lease's holder can be of an earlier life of the etcd.
- After a move the old leader of three members can still save to the old place, and the copy would read the new one.
- A copy whose source moved on to the next minor may hold that minor's data, which the recorded version cannot read.
- A `Backup` that tried for good would hold an upgrade without end.
- Deltas alone do not count: etcd-backup-restore copies nothing then, and reports success ([copier.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/copier/copier.go#L121-L125)).
- The bucket's credentials lie in the namespace of every tenant on the class, so a key beside the copy would open it to all of them.

## Consequences

- A compaction that runs across a `Backup`'s snapshot saves an older set later, and the copier takes the set saved last (`todo.md`).
  The copy then lacks the seal, and its rehearsal fails the `Backup`.
  With rehearsals off, or no answer within a day, the `Backup` is `Ready` and not rehearsed, and a restore from it refuses the copy at its seal check.
- A `Backup` that came back with another UID, or without its status, is `SealLost` for good.
  Lodia never seals it again, since its source may be empty by then.
- Every `Backup` costs its source a full snapshot, which counts toward the class's `retention.fullSnapshots`.
- The Secrets in a copy can be read only with the keys that the management cluster holds ([Keep the CA keys](../operate/ca-keys.md#the-management-cluster-itself)).
  With `spec.apiServer.encryption.provider: identity` the tenant's Secrets lie there in plain text.

## Code

- `internal/controller/datastore/backup.go` — the seal, the copy and the keys, held by `TestABackupIsSealedCopiedAndRestoredByAJob`.
- `internal/controller/datastore/copydeletion.go` — the registrations and the copy's end, held by `TestADeletedBackupRegistersItsRestoresBeforeItsMark`.
- `internal/controller/pki/secrets.go` — `backupKeys`, held by `TestARestoreCopiesTheBackupsKeysBehindANewOne`.
