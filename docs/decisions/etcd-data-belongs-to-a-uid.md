# An etcd's data belongs to the UID of its `ControlPlane`, never to its name

Decided 2026-10-24.

## Decision

- **A new `ControlPlane` never starts on what another of its name left behind.**
  While volumes or a StatefulSet of another UID stand under its name, it waits with `VolumesExist` until a person deletes them.
- **The builder reads a `ControlPlane` live before it makes its StatefulSet,** and makes none for one that is being deleted or gone.
  The claim of such an etcd would stay, and hold up the next `ControlPlane` of the name.
- **Volumes carry the UID as a label,** from the StatefulSet's claim template, and a deletion takes only those that carry it.
- **In the volume a note beside etcd's data names the UID and the member,** and [no etcd starts](lodia-runs-etcd-itself.md) on another's.
- **Below the class's prefix, snapshots lie under UIDs alone:** `<namespace UID>/controlplanes/<UID>`, and the copy of a `Backup` under `<namespace UID>/backups/<UID>`.
  The namespace's UID comes first, so that a bucket's policy can keep credentials to one namespace.
- **To start from old data is a restore,** which somebody asks for ([restore-replaces-the-source](restore-replaces-the-source.md)).
- **No empty etcd starts under a cluster CA that is older than its `ControlPlane`,** by more than the minute that the operator's clock may be behind the API server's.
  A `CredentialRotation` of the cluster CA is the owner's word that it may start empty.

## Why

- A StatefulSet attaches any claim that has the right name, whatever its labels say ([stateful_pod_control.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/statefulset/stateful_pod_control.go#L381-L405)).
  So the operator goes by the label, and what starts etcd by the note.
- With names in a prefix, a tenant would find the snapshots of its predecessor under its own.
- All UIDs have one length, so no tenant's prefix begins another's.
- CA Secrets that came back without their data would lead the old nodes into an empty cluster.

## Consequences

- A volume without the label is kept, which is the safe side.
- A management cluster comes back only with its UIDs, from a snapshot of its etcd ([Keep the CA keys](../operate/ca-keys.md#the-management-cluster-itself)).
  After a tool that creates the objects anew, Lodia takes its own volumes for another's.

## Code

- `internal/controller/datastore/datastore.go` — `foreignClaims`, held by `TestVolumesExist` and `TestForeignEtcd`.
  `confirm` is the live read, held by `TestNoEtcdIsMadeForAControlPlaneThatOnlyTheCacheStillShows`.
- `internal/etcd/statefulset.go` — `claimTemplate`, held by `TestTheClaimTakesItsSizeItsStorageClassAndItsRecordFromTheClass`.
- `internal/etcd/helper/start.go` — `volume`, which reads the note, held by `TestAVolumeOfAnotherIsForeign`.
- `internal/objectstore` — `OwnPrefix`, held by `TestOnlyAnObjectsOwnPrefixIsDeleted`.
- `internal/controller/datastore/restore.go` — `caPredates`, held by `TestACAOlderThanItsControlPlaneStartsNoEmptyEtcd`.
