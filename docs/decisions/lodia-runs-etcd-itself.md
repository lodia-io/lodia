# Lodia runs each tenant's etcd itself

Decided 2027-01-01.

## Decision

- **A tenant's etcd is upstream's own image in a StatefulSet that Lodia renders.**
  Its template holds etcd's flags, but for the three that say which cluster starts.
  No second operator and no kind of its own stands between.
- **In etcd's container a program of Lodia's, `lodia-etcd`, runs first and decides whether etcd starts.**
  It goes by what the volume holds and by a word on its pod, and adds those three flags.
- **[The builder](one-controller-builds-a-control-plane.md) renders, and a controller with a queue of its own looks after the members.**
  It alone gives that word, replaces a pod and may change the list of members.
  The two meet in the StatefulSet, where [each field has one writer](independent-controllers.md).
- **An empty etcd begins only for a tenant of which no cluster is on record.**
  The word for it goes on record before the pod gets it, and is never obeyed twice.
- **A volume says whose it is:** a note beside etcd's data names the `ControlPlane`'s UID and the member.
  On another's volume no etcd starts.
- **What could lose data waits for a person.**
  Where a tenant that has lived finds its volume empty, no etcd starts, and `DatastoreReady` says what to do.
- **The pod holds no credential of the management cluster,** and may dial its members and the DNS alone.

## Why

- etcd 3.5 is supported [for a year after 3.7.0](https://kubernetes.io/blog/2026/05/20/etcd-370-beta/), which came out [on 2026-07-08](https://github.com/etcd-io/etcd/releases/tag/v3.7.0).
  etcd-druid, which ran the tenants' etcds before, has 3.5.27 [compiled into its wrapper](https://github.com/gardener/etcd-wrapper/blob/v0.8.5/go.mod#L10), and [its step to 3.6](https://github.com/gardener/etcd-druid/issues/1354) is open.
- **A member without its data must not vote.**
  With `--initial-cluster-state=existing` and an empty volume etcd takes [its old ID](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/bootstrap.go#L323-L353), though what it had acknowledged is gone.
  It looks whether it had started before [only as a new cluster begins](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/bootstrap.go#L364-L366).
- **A pod cannot tell a new tenant from one that lost its volume:** both have an empty directory.
  The operator can, by the StatefulSet and its claims.
- **An operator can stop between any two writes.**
  With the word on record the next one goes on with the same word, and the cluster's ID follows from it.
- An etcd can leave a question unanswered, and with a queue of its own that holds up no pass of the builder.

## Rejected

- **etcd-druid with etcd-wrapper and etcd-backup-restore:** a newer etcd takes [a release of each](https://github.com/gardener/etcd-druid/issues/1354).
- **[etcd-io/etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/docs/roadmap.md):** one more operator and kind to install and to wait for, and its backups are planned for v0.4.0.
- **A script or a launcher in the pod that changes the members,** as [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.89/control-plane-operator/controllers/hostedcontrolplane/v2/assets/etcd/statefulset.yaml#L241-L248), [Kubermatic](https://github.com/kubermatic/kubermatic/blob/v2.31.5/cmd/etcd-launcher/pkg/etcd/cluster.go#L236-L255) and [k0smotron](https://github.com/k0sproject/k0smotron/blob/v2.3.5/internal/controller/k0smotron.io/k0smotroncluster_etcd.go#L632-L636) have it.
  Each pod would decide by what it sees, and the tenant's past is in the operator's records.
- **etcd compiled into a program of Lodia's:** what runs would be a build of ours, and not the one that etcd's project releases.
- **An interface for a second engine:** it would have one implementation.

## Consequences

- **A tenant has one member, also with `highAvailability`,** and `DatastoreReady` says so.
- **Nothing saves a tenant's etcd, and no restore starts:** `BackupReady`, a `Backup` and a `ControlPlane` with `restoreFrom` say so.
- **A tenant whose volume is lost is down until a person puts the data back.**
- **To begin empty again, a person pauses the `ControlPlane`,** deletes the StatefulSet and its claims, and ends the pause once they are gone.
  Over a claim that stands, the next StatefulSet takes up the cluster that it finds; over one that is going it begins none.
- **A change of `lodia-etcd` restarts every etcd,** each [as the release reaches it](release-by-grant.md), since its image is in the pod's template.
  So what that program links is kept small.
- A StatefulSet rolls nothing itself (`OnDelete`).
  A pod of an older template is replaced once the cluster answers, or after a minute without an answer, and never while its claim is marked for deletion.
- A newer etcd comes with a release of Lodia.

## Code

- `internal/etcd` — the objects, held by `TestTheRenderIsPinned`, `TestABirthIsDecidedOnceAndNeverOverAClaim` and `TestAnApplyOfTheBuildersLeavesWhatTheMembersControllerWrote`.
- `internal/etcd/members` — the members' controller, held by `TestABirthEndsTheSameUnderAControllerThatEndsAfterEachWrite` and `TestAFormedTenantWhoseVolumeIsEmptyWaitsForAPerson`.
- `cmd/lodia-etcd`, `internal/etcd/helper` — the program, held by `TestWithoutDataAndWithoutAWordNoEtcdStarts`, `TestNoWordIsObeyedTwice` and `TestAVolumeOfAnotherIsForeign`.
- `internal/etcdpage` — what the operator and that program tell each other.
- `internal/versions/versions.go` — etcd's version and its image.
- `.golangci.yml` — who may import these packages and etcd's server, and who may change a member.
