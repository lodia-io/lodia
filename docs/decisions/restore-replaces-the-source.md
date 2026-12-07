# A ControlPlane restored from a Backup replaces the Backup's source, and runs no controller manager until it is released

Decided 2026-10-27.
The `Backup`, its seal and its copy, the restore and the hold until the release are built.

## Decision

**A restore replaces.**
A `ControlPlane` with `spec.restoreFrom` starts its etcd from a `Backup` of another `ControlPlane`, its source, and takes the source's place: the same objects, their UIDs, the volumes and load balancers they name.
Cloning beside a live source is left to tools that restore through the API, such as Velero, which give every object a new UID ([restore.go](https://github.com/vmware-tanzu/velero/blob/v1.18.4/pkg/restore/restore.go#L2416-L2435)).
The restored `ControlPlane` gets new CAs, a new ServiceAccount key and a new encryption key first in its configuration, so the source's nodes and tokens are not trusted, and nodes join it anew; under `serviceAccount.discovery: Public` its new UID makes it a new issuer, which the platform registers with its clouds again; a restore that keeps the source's CAs, or its issuer, is phase 3's.

**Inert until released.**
The controller manager runs only once `spec.restoreFrom.release` is `Released` and no `ControlPlane` with the Backup's source UID exists in the namespace.
`release` may be `Released` when the `ControlPlane` is created, for a source that is already gone ([the field](../api/controlplane.md#spec)).
Until then Workloads renders the controller manager at 0 replicas; `APIServerReady` counts a component Lodia runs at 0 on purpose as available, its message saying the controller manager is held, so `AccessReady`, Tenant and Health, which wait on it, go on.
The API server serves the restored data, and the scheduler runs, harmless without nodes.
Health reports `ControllersLeading=False`, reason `AwaitingRelease`, or `SourceExists` while the source does ([reasons](../api/controlplane.md#conditions-and-their-reasons)).

**The release goes through published conditions.**
Once `release` is `Released` and no `ControlPlane` with the source's UID exists, Workloads scales the controller manager up only when `AddonsApplied` is True for that generation: Tenant applies the cluster's objects first, and no controller calls another.
Its Deployment asking for replicas records the release, so a later `AddonsApplied` that is not True never stops the controllers of a live cluster, and a person who scales the controller manager by hand releases the restore.
Were the held controller manager unavailable instead, `AccessReady` would wait on `APIServerReady`, Tenant on `AccessReady`, and the release on Tenant: a deadlock.

**The seal.**
Before it copies, the backup reconciler of the Datastore controller puts the key `/lodia.io/backups/<Backup UID>` (`BackupSealKey`) into the source's etcd, asks etcd-druid for a full snapshot, and copies only once the full snapshot Lease `<cp>-etcd-full-snap` has reached that key's revision: an `EtcdCopyBackupsTask` with `maxBackups: 1` and no `maxBackupAge`, from the source's prefix to `<class prefix>/<namespace UID>/backups/<Backup UID>`, which nothing writes again.
Deltas do not count: the copy takes the newest full snapshot with the deltas after it, and nothing from deltas alone ([miscellaneous.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/miscellaneous/miscellaneous.go#L196-L214)), which is all a store moved through `<cp>-etcd-backup` holds until its next scheduled full snapshot, and a copy that finds nothing succeeds ([copier.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/snapshot/copier/copier.go#L121-L125)).
A finished `EtcdOpsTask` names no revision ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/api/core/v1alpha1/etcdopstask.go#L137-L161)), so the reconciler asks again until the Lease shows the seal, each time no sooner after the last task finished than the `Backup` has run, at most an hour, since each costs the source a full snapshot; a Lease created before the source's `Etcd` is a predecessor's and counts for nothing.
The copy holds the source's data at least up to the seal, but for one race with etcd-druid's compaction ([Consequences](#consequences)).
The `Backup` records where the copy is, the seal's revision, and the source's name, UID, version and network ([fields](../api/controlplane.md#backup)), and outlives its source.

**The restore checks before it starts anything.**
The Datastore controller copies only from the store the `Backup` records, and only while it equals the class's store; then it requires the seal key in the restored etcd.
Otherwise it reports `DatastoreReady=False`, `RestoreFailed`, cleans up nothing and lets no API server start ([the other reasons](../api/controlplane.md#conditions-and-their-reasons)).

**One transaction unbinds the data from the source.**
Before any API server reads the data, one conditional transaction keyed `/lodia.io/restores/<ControlPlane UID>` (`RestoreMarkerKey`) deletes the Nodes, the Leases in `kube-system` and `kube-node-lease`, the CertificateSigningRequests, PodCertificateRequests, bootstrap token Secrets and `extension-apiserver-authentication`, and creates the key.
etcd compares a missing key as one created at revision 0 ([apply.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/apply.go#L562-L585)), so the transaction is sent on every pass that finds no marker and does nothing once done; no status says whether it ran.
A pass that finds the marker sends none: etcd refuses a transaction with a Put at its space quota even when the comparison takes the other branch ([quota.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/quota.go#L160-L173)), which would stop a full but healthy tenant.
Before it, the controller asserts that it deletes fewer than 10240 keys, the limit at which etcd-backup-restore could no longer replay the transaction from a delta snapshot ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/types/restorer.go#L27)).
VolumeAttachments stay: deleting them would leave the cloud's attachments behind, which the restored cluster then cannot detach.
The keys are the API server's own under its default prefix, Nodes as `minions` ([default_storage_factory_builder.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/kubeapiserver/default_storage_factory_builder.go#L45-L53)), so `apiServer.extraArgs` refuses `etcd-prefix` and `etcd-servers-overrides`, and an envtest per supported minor pins them.

**Durable before ready.**
A full snapshot follows the transaction, and `DatastoreReady` turns True only once a snapshot Lease shows it in the store: a member that loses its volume afterwards restores the cleaned data, not the source's.
Datastore asks for it again as the backup reconciler does for the seal's, timed from when the `Etcd`'s `Ready` condition turned True instead of from the `Backup`'s start, since etcd-druid takes no on-demand snapshot before ([ondemandsnapshot.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdopstask/handler/ondemandsnapshot/ondemandsnapshot.go#L181-L188)), and from the `Etcd`'s creation while it is not True or, for a task etcd-druid ran rather than rejected at admission ([reconcile_task.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdopstask/reconcile_task.go#L83-L121)), when it turned True after etcd-druid admitted the task ([utils.go](https://github.com/gardener/etcd-druid/blob/v0.39.2/internal/controller/etcdopstask/utils.go#L91-L94)).
Datastore then writes `status.restore` ([field](../api/controlplane.md#status)), and from then on the restore needs the `Backup` no more: an `Etcd` created again restores from the `ControlPlane`'s prefix, and an etcd that lost the marker is checked against the seal of the `Backup` that status names.

**The encryption key stays in the management cluster.**
Once the copy has succeeded, and before the `Backup` is `Completed`, the backup reconciler writes `<backup>.encryption-config` (`BackupEncryptionConfigSecretName`), owned by the `Backup`, immutable, with every key of the source's encryption configuration as it is then.
PKI keeps every provider it ever wrote there, so it holds every key that encrypted anything in the copy.
The reconciler never puts a key in the bucket, whose credentials sit in every tenant namespace on the class.
PKI copies those providers once into the restored `ControlPlane`'s configuration, behind a new key of its own, and never reads the `Backup`'s keys again; while it has not, PKI reports `CertificatesReady=False`, `WaitingForBackup`, quoting the `Backup`'s `Ready`, or `RestoreFailed` for a `Backup` no restore waits for and for keys it cannot read, and writes no Secret, so that the restore's CAs and keys are born in the pass that writes its first etcd generation.
It records that `Backup`'s UID on the configuration and reports `WaitingForBackup` with both UIDs when `status.restore` names another: a person who removed the finalizer below and created a successor of the same name would give the restore the keys of another `Backup` than the one it restores; PKI checks the UID and not the keys, so a restore of another UID is refused even where its keys would read the data.
Until `status.restore` is set, it reports the same wait while the `Backup` of that name has another UID than the configuration records, so that no API server starts on keys the restore may not match; the wait ends once `status.restore` names the recorded UID.
Whether it will, PKI cannot tell: which `Backup` the restore copied shows in no status PKI reads, so the message names no outcome and points to `DatastoreReady`.
PKI never replaces the configuration: a lost `status.restore` is rebuilt while the API server may already run on it.
Keys PKI copied from a successor after the Datastore pinned its predecessor are found only once `status.restore` names that predecessor, and Workloads can start the API server on them before PKI's next pass.
The finalizer `lodia.io/restore-source` keeps a sealed `Backup` until each `ControlPlane` that needs it has that configuration and a completed restore, which reads the `Backup`'s store and seal: until the `Backup`'s deletion marks its copy as going, each one restoring from it, by name until its restore is complete and by the UID `status.restore` names after; once the copy is marked, which `CopyDeleted`'s presence records whatever the deletion decides later, each one registered on it in `lodia.io/restores` and each whose restore of it completed and lacks keys of its own.
The registrations are made before the mark, by the backup reconciler for every `ControlPlane` of the namespace not being deleted whose `restoreFrom` names the `Backup` and whose restore is not recorded, and by the Datastore controller for its own before it creates a restore's copy task; each is a patch locked on the `Backup`'s `resourceVersion`, and so is the mark, a status apply, so a registration lands before the mark, which counts it, or meets the mark and is refused with `RestoreFailed`.
It holds `<backup>.encryption-config` as well, which the garbage collector deletes while a `Backup` deleted in the foreground still exists ([garbagecollector.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/controller/garbagecollector/garbagecollector.go#L634-L659)).
A `ControlPlane` without that configuration holds the `Backup` only while those keys exist, whoever controls them: one created once they are gone could never get them, and would hold it for good.
A `Backup` deleted before it is `Completed` waits for no restore, since none can use it, and goes once its partial copy is deleted, after its tasks.
A deleted `Backup`'s copy goes with it on S3 and S3-compatible stores, with the credentials of the class it recorded in `status.snapshots.datastoreClassName` while that class names the store it recorded, unless `lodia.io/keep-snapshots: "true"` keeps it ([Backup](../api/controlplane.md#backup), [one-client-for-a-store](one-client-for-a-store.md)).
PKI adopts no Secret under its names for a restored `ControlPlane`: one that exists is `SecretsExist`, but one that names this `ControlPlane` as its controller, which is how a Secret of its own goes back after a loss.
The platform backs up Lodia's Secrets, as it must for the CAs ([Keep a copy of the CA keys](../operations.md#keep-a-copy-of-the-ca-keys)); a KMS provider is the long-term path, its key wrapped beside the snapshots.

**A management cluster comes back only with its UIDs.**
Datastore refuses to start an empty etcd when the cluster CA PKI adopted was issued before the `ControlPlane` existed, `DatastoreReady=False`, `CAPredatesControlPlane`: that is an identity whose data is lost, and old kubelets would follow it to an empty cluster.
Only a backup that keeps UIDs and status, an etcd snapshot of the management cluster, recovers one.
A `Backup` carries its own UID in the annotation `lodia.io/sealed-uid` once it is `Completed`, since an annotation survives such a restore and a UID does not; one that carries another UID, or the annotation without its `Completed` status, has lost the status that says where its copy is, and is `SealLost` for good instead of being sealed again from a source that may be empty.

**What platforms do.**
They point nothing that holds credentials outside the cluster at a restored `ControlPlane` before its release: a cloud controller manager, CSI controllers, external-dns, Cluster API infrastructure.
Lodia's Cluster API provider reports it uninitialized until then.

**Not built: an authorization of its own.**
Creating a `ControlPlane` with `restoreFrom` reads the `Backup`'s data.
A ValidatingAdmissionPolicy could require a `restore` verb on the named `Backup`, but `backupRef` is local to the namespace, so whoever creates a `ControlPlane` there already reaches the namespace's data; the docs say so, and `todo.md` keeps the policy.

## Why

- **The properties that make a copy dangerous are the ones a replacement needs.**
  The same UIDs, volume handles, load balancer names and DNS owner that let a restore take over the source's world make a clone beside it destructive: a cloud controller manager names load balancers after Service UIDs ([cloud.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/cloud-provider/cloud.go#L89-L98)).
  One meaning has to be chosen, and every etcd-level product chose replace.
- **Everyone deactivates the source before activating the copy.**
  Gardener stops the source's API server and tears it down before it restores ([control_plane_migration.md](https://github.com/gardener/gardener/blob/v1.154.0/docs/operations/control_plane_migration.md#L26)), and its proposal for an unreachable source wanted the control plane in the source "deactivated before it is activated in the destination" ([GEP-17](https://github.com/gardener/enhancements/blob/08d31385137a519c06396f34dee8bd06386dbc7c/geps/0017-shoot-control-plane-migration-bad-case/README.md#L5)); HyperShift deletes the HostedCluster first ([same-cluster-restore.md](https://github.com/openshift/hypershift/blob/v0.1.86/docs/content/how-to/disaster-recovery/scenarios/same-cluster-restore.md#L70-L83)); `clusterctl move` pauses the source ([move.md](https://github.com/kubernetes-sigs/cluster-api/blob/v1.14.3/docs/book/src/clusterctl/commands/move.md#L31-L39)).
  Lodia sees a source on its own management cluster, so it checks cheaply; for one it cannot see, the owner's release is the assertion.
- **The inert phase still pays.**
  The owner can check the copy while the source is intact, as Stork keeps a migrated application scaled to 0 until it is activated ([migration.go](https://github.com/libopenstorage/stork/blob/v25.1.0/pkg/migration/controllers/migration.go#L212-L215)), and it covers a source Lodia cannot see.
  In `gateway` mode a copy with its source's hostnames holds no route while the source exists, so that check goes through a port-forward to the copy's Service ([operations](../operations.md#replace-a-cluster-from-a-backup)).
  In `loadBalancer` mode a copy is built while its source exists once konnectivity's address is known, named in `endpoint.loadBalancer.konnectivity.host` or got by its own load balancer, so a copy that keeps its source's addresses names both hosts; one that names `host` alone while its own `konnectivity.annotations` ask for the address the source's konnectivity load balancer holds is not built until the source goes.
- **The release is spec, not a token or a status.**
  A server-side apply drops an annotation its applier stops declaring, the schema's CEL cannot read annotations, and a status is lost on a move or a restore of the management cluster; a one-way field in spec fails a sync loudly instead.
- **A seal key proves identity, not only completeness.**
  A revision alone proves a gap-free chain up to it of some etcd; the key proves this `Backup`'s, and that the copy reached it.
- **Segla's own uses are replacements:** rollback, recovery from data loss and, in phase 3, a region that comes back.

## Rejected

- A clone beside a live source with Lodia's own guards — the list of what acts outside a cluster has no end, and the safe order is the operator's checklist, not a controller's.
- Fencing across management clusters — Gardener built owner checks for it and removed them as "very difficult to manage in a multi-node ETCD setup" ([#6302](https://github.com/gardener/gardener/issues/6302)).
- Holding the controller manager through the lease, as the hold does — it fails open by design and races the controller manager's first start.
- A release annotation in the style of `lodia.io/maintain-requested-at` — see Why.
- The record in `status.datastore` — Datastore writes that whole only while an `Etcd` exists, its `endpoints` and `members` required, so every pass without one would drop the record; with both optional, `status.datastore` present would no longer mean the store exists, as Lifecycle, Workloads and the metrics read it.
  For the same reason a `ControlPlane`'s snapshots are recorded in `status.snapshots`, beside it, which outlives the `Etcd`.
- Guarding the cleanup with a status field — a status is lost with a move, a stale cache or an operator rollback; the key in etcd is not.
- A fixed marker key — a `Backup` of the restored cluster would carry it, and restoring from that `Backup` would skip the cleanup.
- Detecting a restore and rolling the API server — a restored `ControlPlane` is new, so no client of the source holds its revisions ([dedicated-etcd-by-default](dedicated-etcd-by-default.md)).

## Consequences

- The restored cluster's `kube-system` UID, the cluster ID some tools use, is the source's.
- Every `Backup` takes a full snapshot of its source's etcd, which counts toward the class's `retention.fullSnapshots` ([what it keeps](../README.md#a-tenant-namespace)).
- Until etcd-backup-restore orders snapshot sets by revision, a `Completed` `Backup` may lack its seal: its copier takes the set whose full snapshot was saved last ([miscellaneous.go](https://github.com/gardener/etcd-backup-restore/blob/v0.45.3/pkg/miscellaneous/miscellaneous.go#L175-L177)), which an etcd-druid compaction Job running across the `Backup`'s full snapshot saves below the seal; the restore's seal check refuses such a `Backup` (`todo.md`).
- The phase 2 gate restores a `Backup` ([roadmap](../roadmap.md)).

## Code

- `api/v1alpha1` — `RestoreFrom` with `Release`, `BackupStatus` with its `Ready` condition, `RestoreStatus`, `SnapshotLocation` and `BackupSnapshotLocation` with `StoreSecretFields`, the name `BackupEncryptionConfigSecretName`, the annotation `SealedUIDAnnotation`, the finalizer `RestoreSourceFinalizer` and the reasons in `conditions.go`; `test/api/validation_test.go` holds their rules.
- `internal/contract` — the etcd key `BackupSealKey`.
- `internal/controller/datastore/backup.go` — the backup reconciler: the seal, the snapshot it waits for, the copy, the encryption keys, the mark and the finalizer; `copydeletion.go` the registrations, the mark of a copy as going and its deletion; `internal/etcddruid` dials a tenant's etcd for it and for the restore, and runs their tasks.
- `internal/controller/datastore/restore.go` — the restore: the checks before the first `Etcd` and its copy, the seal check, `Cleanup` with its `RestoreMarkerKey`, the full snapshot it waits for and `status.restore`, and `CAPredatesControlPlane`; `datastore.go` runs them in a pass and keeps an `Etcd` that starts on the store at one member until the restore is complete; `restore_test.go` holds them.
- `test/restorekeys` — the keys `Cleanup` deletes, against the API server of each minor Lodia runs (`make restore-keys`).
- `internal/restore` — the source both Workloads and Health look for, the `ControlPlane`s a `Backup`'s events bring a pass for in Datastore and PKI, and `Failed`, the `Backup`'s `Ready` that both report as `RestoreFailed` instead of waiting for it, PKI while the restore waits for the keys and Datastore after, which holds `Final`, where the backup reconciler stops.
- `internal/controller/pki/secrets.go` — `held`, which adopts nothing for a restore, `backupKeys`, the `Backup`'s providers behind a new key in the first encryption configuration, and the check of its `lodia.io/backup-uid` against the `Backup` of that name until `status.restore` is set and against `status.restore` after, and `issue`, which writes no Secret for a restore until it has those providers; `restore_test.go` holds them.
- `internal/controller/workloads/workloads.go` — `release`, the held message and the hold, `ran`, the record of the release, and `replacements`, which brings a pass for each `ControlPlane` whose source changes; `restore_test.go` holds them.
- `internal/controller/health/health.go` — `AwaitingRelease`, with what `actedOn` lists in the tenant, and `SourceExists`; `restore_test.go` holds them.
- `test/e2e/restore_test.go` — the gate's `TestRestoreGate`, on a real etcd-druid and S3 store.
