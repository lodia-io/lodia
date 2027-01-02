# Every tenant has an etcd of its own

Decided 2026-10-24.

## Decision

- **Each `ControlPlane` has an etcd in its own namespace,** which [Lodia runs itself](lodia-runs-etcd-itself.md) from a `DatastoreClass`.
- **A class is resolved once, when the etcd is created, and recorded on its StatefulSet and on each volume claim.**
  A default that moves later changes no running etcd.
  Once its class is gone, an etcd gets no new defaults, and a deletion keeps its volumes.
- **The quota is 4 GiB unless the class says otherwise.**
- **A volume holds at least three times the quota, and 4 GiB more.**

## Why

- Failure stays with one tenant.
  An etcd has one quota for everyone in it, so in a shared one a tenant that fills it stops all the others ([space quota](https://etcd.io/docs/v3.7/op-guide/maintenance/#space-quota)).
- A snapshot holds exactly one cluster, and a restore of it touches no other.
- In a shared etcd, isolation rests on every key range being right, every time.
  One wrong end of a range shows a tenant the Secrets of another.
- [Gardener](https://github.com/gardener/gardener/blob/v1.154.1/pkg/gardenlet/operation/botanist/etcd.go#L72-L81) and [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.86/control-plane-operator/controllers/hostedcontrolplane/v2/assets/etcd/statefulset.yaml#L40-L41) run an etcd for each control plane, too.
- **Three quotas,** since a running etcd's volumes never grow.
  A defragmentation writes [a copy beside the database](https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/backend/backend.go#L481-L507).
  To put data back beside what failed takes three: the old database, the snapshot's file and what is restored from it.
- **4 GiB more, for etcd's log.**
  etcd keeps it since its last snapshot on disk, which comes by the number of writes, whatever their size, and deletes its files [every 30 seconds](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L94).
  In a test of etcd 3.7.5 with a snapshot every 1,000 writes, 60 writes of 1 MB a second made a log of 2.5 GiB within 90 seconds.

## Rejected

- **A shared etcd by default:** it takes fewer pods, but it gives no tenant a quota, and its outage is everybody's.
- **kine with SQL or NATS:** one more kind of storage to know, and [without an access control of its own](https://github.com/k3s-io/kine/blob/v0.18.0/pkg/server/server.go#L37-L41), so each tenant would need a database and a user.

## Consequences

- A lost quorum is brought back by hand ([runbook](../runbooks/etcd-quorum.md)).
- An edit of what a class gives etcd's pods restarts every etcd on it, each in its tenant's window ([upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md)).
  Another size or storage class of its volumes reaches only an etcd that is created after it.
- Not built: hibernation.

## Code

- `internal/controller/datastore` — [the part of the builder](one-controller-builds-a-control-plane.md) that chooses the class and keeps to it, held by `TestRecordedClass` and `TestClassGone`.
- `internal/etcd/statefulset.go` — the StatefulSet from its class, held by `TestTheClaimTakesItsSizeItsStorageClassAndItsRecordFromTheClass` and `TestWithoutAClassTheStatefulSetKeepsAllThatTheClassAndTheDefaultsGave`.
- `api/v1alpha1/datastore_types.go` — the default quota, and the rule on the volume.
