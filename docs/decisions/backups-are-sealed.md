# A `Backup` is sealed by a key in its source's etcd

Decided 2026-10-27.

## Decision

- **Lodia writes a key with the `Backup`'s UID into the source's etcd, and copies once a full snapshot has reached it.**
  A restore requires that key in the etcd that comes back.
- **The copy is the newest full snapshot with the deltas after it,** under a prefix of the `Backup`'s own, where nothing else ever writes.
- **The encryption key never goes into the bucket.**
  It stays beside the `Backup` as the Secret `<backup>.encryption-config`, with every key that encrypted anything in the copy.
  PKI puts them behind a new key of the restored `ControlPlane`.
- **A `Backup` is held for those that restore from it.**
  Each `ControlPlane` registers on it before the copy is marked as going, or is refused.
- **On S3 its copy goes with it,** unless `lodia.io/keep-snapshots` says otherwise ([Back up a cluster](../guides/backup.md#delete-a-backup)).

## Why

- A revision shows only that some etcd has no gap up to it.
  The key shows that this is the `Backup`'s own source, and that the copy reached it.
- A finished snapshot task names no revision ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/api/core/v1alpha1/etcdopstask.go#L137-L161)).
  So Lodia asks again until the snapshot Lease shows the seal.
- Deltas alone do not count: etcd-backup-restore copies nothing then, and reports success ([copier.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/copier/copier.go#L121-L125)).
- The bucket's credentials lie in the namespace of every tenant on the class, so a key beside the copy would open it to all of them.

## Consequences

- A `Completed` `Backup` can lack its seal, and a restore then refuses it.
  A compaction that runs across its snapshot saves an older set later, and the copier takes the set saved last (`todo.md`).
- A `Backup` that came back with another UID, or without its status, is `SealLost` for good.
  Lodia never seals it again, since its source may be empty by then.
- Every `Backup` costs its source a full snapshot, which counts toward the class's `retention.fullSnapshots`.
- The Secrets in a copy can be read only with the keys that the management cluster holds ([Keep the CA keys](../operate/ca-keys.md#the-management-cluster-itself)).
  With `spec.apiServer.encryption.provider: identity` the tenant's Secrets lie there in plain text.

## Code

- `internal/controller/datastore/backup.go` — the seal, the copy and the keys, held by `TestABackupIsSealedAndCopied`.
- `internal/controller/datastore/copydeletion.go` — the registrations and the copy's end, held by `TestADeletedBackupRegistersItsRestoresBeforeItsMark`.
- `internal/controller/pki/secrets.go` — `backupKeys`, held by `TestARestoreCopiesTheBackupsKeysBehindANewOne`.
