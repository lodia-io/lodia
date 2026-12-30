# An etcd's data belongs to the UID of its `ControlPlane`, never to its name

Decided 2026-10-24.

## Decision

- **A new `ControlPlane` never starts on what another of its name left behind.**
  While volumes or an `Etcd` of another UID stand under its name, it waits with `VolumesExist` until a person deletes them.
- **Volumes carry the UID as a label,** and a deletion takes only those that carry it.
- **Below the class's prefix, snapshots lie under UIDs alone:** `<namespace UID>/controlplanes/<UID>`, and the copy of a `Backup` under `<namespace UID>/backups/<UID>`.
  The namespace's UID comes first, so that a bucket's policy can keep credentials to one namespace.
- **To start from old data is a restore,** which somebody asks for ([restore-replaces-the-source](restore-replaces-the-source.md)).
- **No empty etcd starts under a cluster CA that is older than its `ControlPlane`,** by more than the minute that the operator's clock may be behind the API server's.
  A `CredentialRotation` of the cluster CA is the owner's word that it may start empty.

## Why

- A StatefulSet attaches any claim that has the right name, whatever its labels say ([stateful_pod_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/statefulset/stateful_pod_control.go#L381-L405)).
- An empty member restores itself from the newest snapshot under its prefix ([initializer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/initializer/initializer.go#L201-L278)).
  With names in the prefix, a tenant would wake up with the data of its predecessor.
- etcd-backup-restore takes the last `v1/` in a key for its own layout and skips what it misreads ([snapshot.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/snapshot.go#L39-L59)).
  A namespace `team-v1` in the prefix would hide every snapshot, and a member that lost its disk would start empty.
- It lists a prefix without a slash at its end ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/s3_snapstore.go#L590-L596)).
  All UIDs have one length, so no tenant's prefix begins another's.
- CA Secrets that came back without their data would lead the old nodes into an empty cluster.

## Consequences

- A volume without the label is kept, which is the safe side.
- A class's own prefix cannot hold `v1/`, until etcd-backup-restore reads a key relative to its prefix (`todo.md`).
- A management cluster comes back only with its UIDs, from a snapshot of its etcd ([Keep the CA keys](../operate/ca-keys.md#the-management-cluster-itself)).
  After a tool that creates the objects anew, Lodia takes its own volumes for another's.

## Code

- `internal/controller/datastore/datastore.go` — `foreignClaims` and `labelClaims`, held by `TestVolumesExist` and `TestForeignEtcd`.
- `internal/etcddruid/render.go` — `store`, the prefix, held by `TestBackupPrefixHoldsNoName`.
- `internal/controller/datastore/restore.go` — `caPredates`, held by `TestACAOlderThanItsControlPlaneStartsNoEmptyEtcd`.
