# Every tenant has an etcd of its own, run by etcd-druid

Decided 2026-10-24.

## Decision

- **Each `ControlPlane` has an etcd in its own namespace:** one member, or three with `highAvailability`.
- **[etcd-druid](https://gardener.github.io/etcd-druid/) runs it,** from one `Etcd` object that Lodia renders from a `DatastoreClass`.
  Lodia adds what etcd-druid leaves to its user: certificates, NetworkPolicies, `Backup`s and the clean-up after a deleted tenant.
- **etcd-druid changes an etcd only when Lodia asks.**
  It runs without its automatic reconcile, and with leader election.
- **A class is resolved once, when the etcd is created, and recorded on it.**
  A default that moves later changes no running etcd.
  Once its class is gone, an etcd gets no new defaults and no new bucket keys, and a deletion keeps its volumes and snapshots.
- **The quota is 4 GiB unless the class says otherwise, and never more than half of the volume that exists.**

## Why

- Failure stays with one tenant.
  An etcd has one quota for everyone in it, so in a shared one a tenant that fills it stops all the others ([space quota](https://etcd.io/docs/v3.5/op-guide/maintenance/#space-quota)).
- A snapshot holds exactly one cluster, and a restore of it touches no other.
- In a shared etcd, isolation rests on every key range being right, every time.
  One wrong end of a range shows a tenant the Secrets of another.
- [Gardener](https://github.com/gardener/gardener/blob/v1.154.1/pkg/gardenlet/operation/botanist/etcd.go#L72-L81) and [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.86/control-plane-operator/controllers/hostedcontrolplane/v2/assets/etcd/statefulset.yaml#L40-L41) run an etcd for each control plane, too.
- Of the etcd operators that we compared, only etcd-druid takes snapshots on a schedule and [restores a lost member](https://github.com/gardener/etcd-druid/blob/v0.40.1/README.md#L16-L20) from them.
- With its automatic reconcile on, a new etcd-druid would roll every etcd as soon as it starts ([types.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/config/v1alpha1/types.go#L131-L138)).
- A volume has at least four times the quota.
  Beside the database and its log, defragmentation writes a copy ([backend.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/backend/backend.go#L482-L500)).
  The sidecar writes each full snapshot there, too ([etcdutil.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/etcdutil/etcdutil.go#L307-L330)), and what it uploads of it ([utils.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/utils.go#L259-L278)).
  Where backups are on, etcd-druid [asks for more than three](https://github.com/gardener/etcd-druid/blob/v0.40.1/docs/usage/validating-etcd-clusters.md#field-validations).

## Rejected

- **A shared etcd by default:** it takes fewer pods, but it gives no tenant a quota, and its outage is everybody's.
- **[etcd-io/etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/docs/roadmap.md):** a pre-release without backups, to be weighed again once it has them.
- **[Cozystack's etcd-operator](https://github.com/cozystack/etcd-operator):** an early alpha that takes a snapshot only when asked.
- **A StatefulSet of our own with etcd-backup-restore:** it covers one member well, and three only as a fixed number.
- **kine with SQL or NATS:** one more kind of storage to know, and [without an access control of its own](https://github.com/k3s-io/kine/blob/v0.18.0/pkg/server/server.go#L37-L41), so each tenant would need a database and a user.

## Consequences

- etcd has the version that etcd-druid ships, 3.5.27 today, and moves to 3.6 when etcd-druid does ([etcd-druid-assumptions](etcd-druid-assumptions.md)).
- A single member that lost its disk comes back as of its last snapshot, with the revisions of that time, or empty if its class has no store.
  The API server's cache would go on listing objects that are gone, so Lodia finds such a member and restarts the API server, [and then the others](upgrade-order.md).
  It can miss one that came back while no operator ran, so the [runbook](../runbooks/etcd-quorum.md) checks.
  Kubelets and the tenant's own controllers keep what they knew until they list again.
- A lost quorum is brought back by hand ([runbook](../runbooks/etcd-quorum.md)).
- An edit of a class restarts every etcd on it, each in its tenant's window ([upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md)).
  Only edits of its storage, its region and its credentials restart nothing.
- By 2027-03-01 the maintainers decide whether Lodia runs the etcd of a single-member tenant itself.
- Not built: hibernation.

## Code

- `internal/controller/datastore` — [the part of the builder](one-controller-builds-a-control-plane.md) that runs it, and `sample.go`, which finds a restored member.
- `internal/etcddruid/render.go` — the `Etcd` from its class.
  `TestRecordedClass`, `TestClassGone` and `TestQuotaFitsTheVolume` hold it.
- `charts/lodia/values.yaml` — etcd-druid's two settings, which `make chart` checks.
