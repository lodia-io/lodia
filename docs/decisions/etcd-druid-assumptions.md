# What Lodia relies on in etcd-druid and its sidecar

Read at etcd-druid v0.40.1 and etcd-backup-restore v0.46.0.

Any release may change this ([etcd-druid-behind-a-seam](etcd-druid-behind-a-seam.md)).

## Raise etcd-druid's version

1. Take Renovate's pull request, which moves the module, the chart and the image.
   `internal/etcddruid/versions_test.go` fails while they differ.
2. Write the new archive's sum and name into `charts/etcd-druid.sha256`.
3. Move `druidBefore` and `druidAfter` in `test/e2e/etcddruid_nightly_test.go`, which runs the nightly on the pull request.
   `nightly-restore.yml` does not run there: start it on the branch.
   Merge last, once both are green: a red nightly on `main` stops releases.
4. Read the [rows that nothing checks](#nothing-checks-these) at the new version, and what [`todo.md`](../../todo.md#etcd-druid-and-etcd-backup-restore) has for it.
   The code cites the same lines: `grep -rn 'etcd-druid[@ ]v\|etcd-backup-restore[@ ]v' internal`.
   `internal/etcddruid/druidtest` and `druid` in `test/fleet/platform_test.go` write what etcd-druid writes, so change both with them.
5. If its etcd moved, move `EtcdVersion`, `EtcdArchives` and `EtcdImage` in `internal/versions/versions.go`.
6. If its CRDs changed, say so in the next release notes: [people apply them](releases-and-support.md#consequences).

## Nothing checks these

### Reconciles

| What they do | Relied on by |
|---|---|
| A spec reconcile writes `lastOperation` at its start and end only ([reconcile_spec.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_spec.go#L33-L49)), and a request in between waits for the next periodic pass ([register.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/register.go#L61-L64)). | `inFlight`, which waits three minutes at most |
| A spec reconcile that runs when a request lands removes its annotation at its end ([reconcile_complete.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_complete.go#L44-L55)), once it has left `Processing` ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconciler.go#L118-L145)). | `inFlight`: that costs one more reconcile |
| A spec reconcile syncs the StatefulSet ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconciler.go#L119-L142)), then sets `observedGeneration`, then removes the annotation ([reconcile_complete.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_complete.go#L19-L22)). | `Engine.Rollout` and `updatedReplicas` |
| The first reconcile of a new `Etcd`, too, has a run ID and the type `Reconcile` ([reconcile_spec.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_spec.go#L112-L118)). | `served` |
| A spec reconcile renders the StatefulSet ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L117-L205)) and the etcd configuration, whose checksum the members carry ([etcdconfig.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/configmap/etcdconfig.go#L80-L120)), from the `Etcd` without its status. | `settled`: another reconcile of a served spec changes nothing |
| A spec reconcile that changes the number of members turns `ScaleOperationComplete` False ([reconcile_scale.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_scale.go#L51-L83)) until the StatefulSet has that number and etcd no surplus member ([reconcile_spec.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_spec.go#L120-L148)). | `membersHeld` |
| `status.members` calls a member ready while it renews its Lease ([check_ready.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/health/etcdmember/check_ready.go#L59-L111)). | `keptMember` |
| A voter is removed only while the healthy ones that stay are a quorum ([memberremoval.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/memberremoval.go#L207-L216), [selection.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/etcd/selection.go#L21-L55)). | `membersHeld`: a stopped member can read ready for a minute |

### Pods, Jobs and Secrets

| What they do | Relied on by |
|---|---|
| Members, the compaction Job and its pods carry `app.kubernetes.io/managed-by: etcd-druid` and `app.kubernetes.io/part-of: <etcd>` ([helper.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/helper.go#L285-L290)), and a copy Job's pods `part-of: <task>` ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdcopybackupstask/reconciler.go#L389-L400)). | `Writers`: a deletion waits for what may still write into a prefix |
| A copy task stays until its Job is gone ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdcopybackupstask/reconciler.go#L148-L212)). | `CopyGone`, before a prefix is deleted |
| A copy task's name, then `-worker`, is a label of its Job's pods ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdcopybackupstask/reconciler.go#L389-L396)). | the short names `backup-<UID>` and `restore-<UID>` |
| The container `etcd` has one process ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L377-L382), [Dockerfile](https://github.com/gardener/etcd-wrapper/blob/v0.8.5/Dockerfile#L18), [app.go](https://github.com/gardener/etcd-wrapper/blob/v0.8.5/internal/app/app.go#L142)). | `EtcdMemory` |
| `spec.etcd.env` reaches etcd's container alone ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L666-L668)). | etcd's `GOMEMLIMIT` |
| `spec.backup.resources` are the sidecar's in every member, also without a store ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L430)). | a class's `etcd.sidecarResources` |
| `spec.backup.env` reaches the compaction Job, too ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/compaction/reconciler.go#L550)). | no `GOMEMLIMIT` for the sidecar |
| The compaction Job requests 600m and 3Gi without a limit ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/compaction/reconciler.go#L511-L516)), and a copy Job sets no resources ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdcopybackupstask/reconciler.go#L338-L349)). | the [LimitRange](../operate/namespaces.md#quotas-and-limits) that a quota needs |
| The annotation `resources.druid.gardener.cloud/allow-unhealthy-pod-eviction` lets an unhealthy member be evicted, and may go at any time ([poddisruptionbudget.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/poddistruptionbudget/poddisruptionbudget.go#L36-L38)). | `highAvailability` |
| etcd-druid holds a finalizer on every Secret that an `Etcd` names ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/secret/reconciler.go#L44-L101)). | `Secrets`: one that is being deleted still counts as mounted |
| A member's only probe, of readiness ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L383)), is a linearizable read through it ([readycheck.go](https://github.com/gardener/etcd-wrapper/blob/v0.8.5/internal/app/readycheck.go#L50-L58)), so it fails without a quorum. | `DatastoreReady`, the leader that the sampler reports, and `EtcdMemory` |
| etcd-druid changes the StatefulSet while a member is away ([statefulset.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/statefulset.go#L301-L345)), and the roll can take another ([stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.36.0/pkg/controller/statefulset/stateful_set_control.go#L713-L735)). With `MaxUnavailableStatefulSet`, on from Kubernetes 1.37 ([kube_features.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/features/kube_features.go#L1874-L1878)), it takes none that serves, and never ends if member 0 is away ([stateful_set_control.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/statefulset/stateful_set_control.go#L933-L952)). | rule 7 of [the grant](release-by-grant.md), and `Engine.Members` |
| `rollingUpdate` is empty ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L59)), so a deleted pod gets the old revision while its ordinal is below the number of old ones ([stateful_set_utils.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/statefulset/stateful_set_utils.go#L535-L546)). | the order to delete [all members at once](../operate/troubleshooting.md#etcds-members-refuse-each-other) |

### Snapshots and restores

| What they do | Relied on by |
|---|---|
| The sidecar takes the last `v1/` anywhere in a key for its layout ([snapshot.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/snapshot.go#L39-L59)). | the prefix of UIDs, and the schema's rule on a class's prefix |
| With `LimitBased` collection and no retention of deltas the sidecar keeps the newest full snapshots, and the deltas after the newest alone ([garbagecollector.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/snapshotter/garbagecollector.go#L171-L203), [builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L588-L595)). | `retention.fullSnapshots` |
| A copy takes the full snapshot saved last, not that of the highest revision ([miscellaneous.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/miscellaneous/miscellaneous.go#L175-L177)). | a `Backup`'s copy, and the restore's check of its seal (`todo.md`) |
| A member that is new to a running `Etcd` of more than one joins as a learner and restores nothing ([initializer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/initializer/initializer.go#L56-L105)). | a restore, which first asks for one member |
| A single member starts only once it has listed its bucket ([datavalidator.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/initializer/validator/datavalidator.go#L152-L158), [#L320-L328](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/initializer/validator/datavalidator.go#L320-L328)). | rule 7 of [the grant](release-by-grant.md), and `Engine.Members` |
| A revision of a delta is replayed in one transaction of 10,240 operations at most ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/types/restorer.go#L27)). | `restore.Cleanup` |
| A task fails beside another of its `Etcd` ([reconcile_task.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdopstask/reconcile_task.go#L101-L117)), or before the sidecar's first snapshot ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/snapshotter/snapshotter.go#L206-L210)). | `SpaceReconciler` |
| The sidecar writes a full snapshot, then its upload, to etcd's volume ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L503), [etcdutil.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/etcdutil/etcdutil.go#L307-L330), [utils.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/utils.go#L259-L278)). | a class's volume of four quotas |
| A scheduled defragmentation is skipped while the database is under 3 GiB and has little free space ([etcdutil.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/etcdutil/etcdutil.go#L443-L465)). | a class's `defragmentationSchedule` |
| The sidecar reads the S3 credentials from the first key that ends in `.json`, else from one key each ([utils.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/utils.go#L221-L235), [s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/s3_snapstore.go#L273-L366)). | `ParseS3` and `s3Client` |
| For every provider, keys of the credentials Secret name a part of the store ([s3_snapstore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapstore/s3_snapstore.go#L273-L366) for S3). | `status.snapshots.fromSecret` of a `Backup` |

### etcd

| What they do | Relied on by |
|---|---|
| etcd drops old requests after every 10,000 ([etcdconfig.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/configmap/etcdconfig.go#L27)). | the 15,000 requests to a full etcd |
| `UpgradeEtcdVersion` is on by default ([feature-gates.md](https://github.com/gardener/etcd-druid/blob/v0.40.1/docs/deployment/feature-gates.md#L26)) and selects the image `etcd-wrapper-next` ([image.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/utils/image.go#L40-L41)), v0.8.5 ([images.yaml](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/images/images.yaml#L8-L13)), which runs etcd 3.5.27 ([go.mod](https://github.com/gardener/etcd-wrapper/blob/v0.8.5/go.mod#L10)). | `versions.EtcdVersion`, the etcd of tests and rehearsals |
| etcd's checks for corruption stay off ([config.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/embed/config.go#L526-L528), [etcdconfig.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/configmap/etcdconfig.go#L42-L64), [bootstrap.go](https://github.com/gardener/etcd-wrapper/blob/v0.8.5/internal/bootstrap/bootstrap.go#L144-L151)). | the disarm of [a full etcd](free-a-full-etcd.md) |

## A test or a gate checks these

G2 and G3 are [gates](../../test/e2e/README.md), and the nightly is `TestEtcdDruidUpgradeUnderAHeldTenant`.
So is `TestOneMemberRestoredThroughDeltas`, in `nightly-restore.yml`.

### Names and schema

| What they do | Relied on by | Checked by |
|---|---|---|
| etcd-druid's derived names fit while a `ControlPlane`'s has 32 characters at most ([helper.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/helper.go#L225-L247)). | the length of a `ControlPlane`'s name | `test/api/names_test.go` |
| The schema of `Etcd` takes what a class renders. | the schema of `DatastoreClass` | `test/api/etcddruid_test.go` |
| That schema takes no null for an object ([druid.gardener.cloud_etcds.yaml](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/crds/druid.gardener.cloud_etcds.yaml#L2729-L2746)), which an apply leaves of one that it empties ([remove.go](https://github.com/kubernetes-sigs/structured-merge-diff/blob/v6.4.2/typed/remove.go#L171-L173)). | `Content`, which leaves empty objects out | `TestAGrantedClassEditThatEmptiesAnObjectOfTheEtcdRemovesIt` |
| The sidecar parses schedules with robfig/cron v3.0.1 ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/types/snapshotter.go#L68), [go.mod](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/go.mod#L23)). | the pattern of `CronSchedule`, and when the next full snapshot is due | `TestTheBackupSidecarParsesEveryAcceptedSchedule`, while `go.mod` names the same version |

### Reconciles, checked

| What they do | Relied on by | Checked by |
|---|---|---|
| Without its automatic reconcile, etcd-druid reconciles the spec of a new `Etcd`, or on request ([reconcile_spec.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_spec.go#L200-L224)). | `RequestReconcile` | `make chart` for the setting, the nightly |
| A spec reconcile writes a new run ID first, syncs the `Etcd` that this write returned ([reconcile_spec.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_spec.go#L33-L42)), and removes the annotation once it has succeeded ([reconcile_complete.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_complete.go#L44-L55)). | `served` | the nightly |
| Under leader election one etcd-druid reconciles, so a new run ID is a later reconcile, and its Deployment shows the version. | `served` and `druidPending` | `make chart` for the setting, the nightly |
| The StatefulSet has the name of its `Etcd`, which controls it, and the label `app.kubernetes.io/managed-by: etcd-druid` ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L125-L140)). | `DatastoreReady` and the watch that brings it | every gate for the name and the owner, `TestTheCacheHoldsTheStatefulSetsOfEtcdDruid` for the label |
| A new etcd-druid renders anew every `Etcd` it reconciles. | etcd-druid's version in the operator revision | the nightly |

### Certificates and Services

| What they do | Relied on by | Checked by |
|---|---|---|
| etcd-druid rolls the members only for a Secret of a new name, and the sidecar keeps its first certificate. | PKI's generations of certificates | `TestDatastoreOnKind`, the roll alone |
| The members are reached at etcd-druid's client and peer Services ([helper.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/helper.go#L22-L30)). | the names in PKI's certificates | `internal/controller/pki/names_test.go` |
| A sidecar passes a snapshot request to the leader's peer name ([httpAPI.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/server/httpAPI.go#L662-L683)). | the peer names in the sidecar's certificate | `internal/controller/pki/names_test.go`, `nightly-upgrade` |
| The client port answers `/readyz`: etcd-druid renders no `listen-client-http-urls` ([etcdconfig.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/configmap/etcdconfig.go#L42-L64)). | `lodia-exec wait-etcd` | every gate |
| etcd and the sidecar reach each other at `<etcd>-local` ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L643-L644)). | the names in PKI's certificates | every gate |
| Unless a key is named, etcd-druid reads the CA under `ca.crt` for the members ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L476)) and under `bundle.crt` for its own calls ([snapshot.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/compaction/snapshot.go#L87)). | `dataKey` in `render` | every gate |

### Volumes, labels and ports

| What they do | Relied on by | Checked by |
|---|---|---|
| etcd-druid names the volume claim template after the `Etcd` ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L236)), and deletes the claims of the members that it scales in ([pvccleanup.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/pvccleanup.go#L26-L51)). | `ClaimOrdinal`, and `highAvailability` that comes back | `TestPhase1Gate`, `TestHighAvailabilityRemovedAndRestored` |
| etcd-druid mounts a store's Secret from the `Etcd`'s namespace. | the copy `<cluster>-etcd-backup` | G3 |
| The members carry etcd-druid's default labels and listen on 2380 and 8080 ([constants.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/common/constants.go#L55-L60)). | etcd's NetworkPolicy | every gate, G2 for three members |
| The client Service selects the members by those labels and `app.kubernetes.io/component: etcd-statefulset` ([clientservice.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/clientservice/clientservice.go#L117)). | `ClientEgress` | every gate |
| etcd-druid's own pods carry `gardener.cloud/role: etcd-druid` ([deployment.yaml](https://github.com/gardener/etcd-druid/blob/v0.40.1/charts/templates/deployment.yaml#L12-L19)). | etcd's NetworkPolicy | `make chart`, G3; nothing for an etcd-druid that a platform installs itself |
| The compaction Job's pods carry those default labels, and the Job's name in `app.kubernetes.io/name` ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/compaction/reconciler.go#L716-L725)). | the policy `<cluster>-etcd-compaction` | `TestSnapshotCompaction` |
| The StatefulSet's sidecar is the container `backup-restore`. It names its store by `--storage-provider`, `--store-prefix`, `--store-endpoint-override` and `STORAGE_CONTAINER`, its quota by `--embedded-etcd-quota-bytes`, and mounts the store's Secret from the volume `etcd-backup-secret`, readable by its group ([builder.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L405-L436), [#L554-L564](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L554-L564), [#L882-L922](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/statefulset/builder.go#L882-L922)). | a rehearsal's Job, and a `Backup`'s wait for the members' place | G3 |
| A copy Job's pods take the task's `podLabels` over etcd-druid's ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdcopybackupstask/reconciler.go#L389-L400)). | the policy `<cluster>-etcd-copy` | `TestRestoreGate` |

### Snapshots and restores, checked

| What they do | Relied on by | Checked by |
|---|---|---|
| The full snapshot Lease's holder is the last revision of the newest full snapshot, and never falls ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/health/heartbeat/heartbeat.go#L200-L222)). | `FullSnapshotRevision`, and the same wait of a rehearsal | G3 |
| The sidecar and the compaction Job renew the Leases through the management API ([compactor.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/compactor/compactor.go#L170-L175)). | its ports in two policies | G3, `TestSnapshotCompaction` |
| etcd-druid takes a snapshot on demand only while the `Etcd` is `Ready` ([ondemandsnapshot.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdopstask/handler/ondemandsnapshot/ondemandsnapshot.go#L181-L188)), and the finished task names no revision ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/etcdopstask.go#L137-L161)). | `NoSnapshotYet` and `Resend` | G3, `TestARestoreAsksForItsFullSnapshotOnceEtcdDruidReportsTheEtcdReady` |
| A task that succeeded took a full snapshot after it was created, and saved it ([ondemandsnapshot.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdopstask/handler/ondemandsnapshot/ondemandsnapshot.go#L102-L160), [httpAPI.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/server/httpAPI.go#L303-L315)). | a `Backup`'s copy, `SpaceReconciler` | G3 |
| A copy with `maxBackups: 1` takes one full snapshot with the deltas after it, and one without takes every set ([miscellaneous.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/miscellaneous/miscellaneous.go#L196-L214), [options.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/cmd/options.go#L296)); each copies only what the target lacks ([copier.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/copier/copier.go#L127-L151)). | a `Backup`'s copy, and a restore's | G3 |
| `etcdbrctl restore` ends with 0 and restores nothing from a store without a full snapshot ([restore.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/cmd/restore.go#L33-L36), [miscellaneous.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/cmd/miscellaneous.go#L56-L59)). | `fetch` | G3 |
| `etcdbrctl restore` writes `Restoring from base snapshot` once the store has listed a set, before it fetches it ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/restorer/restorer.go#L190), [miscellaneous.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/cmd/miscellaneous.go#L45-L59)). | `fetch`, which tells a broken set from a store that is away | `TestOneMemberRestoredThroughDeltas`, for a broken set |
| A single member without valid data restores the newest full snapshot and the deltas after it ([initializer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/initializer/initializer.go#L134-L145)). | a restore, and a tenant that lost its volume | G3, `TestOneMemberRestoredThroughDeltas` |
| The sidecar restores under its own default names ([restorer.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/types/restorer.go#L20-L23)), so every restored member has the same cluster ID ([cluster.go](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/membership/cluster.go#L86-L100)). | `RestoredFromSnapshots` | `TestOnlyTheSidecarsNamesGiveTheClusterIDOfARestore` for etcd's part, `TestOneMemberRestoredThroughDeltas` for the sidecar's |
| The full snapshot Lease's time is when the newest full snapshot was taken, and stays while its holder is a higher revision ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/health/heartbeat/heartbeat.go#L203-L216)). | `BackupReady`, which goes by the two Leases. Without deltas, an etcd that started again empty reads `BackupFailed` until its revision passes the holder. | nothing: every gate's class takes deltas |
| The delta Lease's time is renewed after every period, also with nothing to save, but only once the store was listed ([snapshotter.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/snapshotter/snapshotter.go#L688-L699), [heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/health/heartbeat/heartbeat.go#L312-L328)). | the same | G3, for an etcd that is written to |
| The delta Lease's holder is the last revision of the newest delta after the newest full snapshot, once the store lists it, and never falls ([heartbeat.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/health/heartbeat/heartbeat.go#L266-L289), [#L312-L328](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/health/heartbeat/heartbeat.go#L312-L328)). | a rehearsal's wait for its mark's revision | G3 and `TestOneMemberRestoredThroughDeltas` |
| etcd-druid creates both Leases with the store, and deletes them without one ([snapshotlease.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/snapshotlease/snapshotlease.go#L85-L108)). | `BackupReady`, which counts the age of an etcd without a snapshot from them | G3 for the creation |
| An `Etcd` goes once its objects are gone, not their pods ([reconcile_delete.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcd/reconcile_delete.go#L56-L72)), and its compaction Job after it, as its dependent ([reconciler.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/compaction/reconciler.go#L475-L489)). | the deletion, which empties the store last | `TestDeletedTenantSnapshots` for the pods; nothing for the Job |
