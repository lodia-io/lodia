# Lodia frees an etcd that is at its quota

Decided 2026-12-27.

## Decision

- **An etcd that refuses writes at its quota is `DatastoreReady` False, `SpaceExceeded`.**
- **A reconciler of its own frees it, in passes ten seconds apart while that reason stands**:
    1. It reads the status of each voting member; one that names no leader counts as silent.
    2. At first and after a failed compaction it sends 15,000 requests that change nothing, and has each member read its file for a snapshot that nobody keeps.
    3. It has them compact to the newest revision, and waits for each.
    4. It defragments, one after another, each member whose file has 90% of the quota, or a tenth of the quota free in it.
    5. It lifts the alarm, unless a member stays with a file of 90%.
- **A defragmentation waits for a later pass while:**
    - 90% of the quota is in use.
    - More than 256 MiB go from pass to pass.
    - The 10,000 objects that it copies at a time take over three tenths of the memory limit.
    - One failed, for ten minutes or until a tenth of the quota has gone.
- **A quorum is enough:** a member that fails one of the first three steps is left out.
- **A step that goes through a file has ten minutes,** for a disk that hangs.
- **The next pass that finds the etcd open asks for a full snapshot, until one is taken.**
- **A paused or deleted `ControlPlane` is left alone,** but a pass under way ends what it began.

## Why

- At the quota etcd refuses [every put and new lease](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/quota.go#L36-L90).
  A delete frees pages inside the file, only a defragmentation makes it smaller, and nothing in etcd lifts the alarm.
- **Large objects leave the file no room in memory:** etcd keeps its last [10,000 to 15,000 requests](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/server.go#L78-L83) there.
  Each compaction and delete then waits for the disk, [page by page](https://github.com/etcd-io/bbolt/blob/v1.3.12/bolt_unix.go#L60-L65).
  An `Etcd` has no field to keep fewer or to read the file, so step 2 stands in (`todo.md`).
- **A defragmentation holds what it copies at a time up to three times,** as [pages](https://github.com/etcd-io/bbolt/blob/v1.3.12/db.go#L1112-L1121) and as [copies](https://github.com/etcd-io/bbolt/blob/v1.3.12/db.go#L461-L464).
  A member without that memory is killed.
- **One during a compaction copies what is about to go.**
  Asked at its own address, a member answers only [after its own compactions](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L204-L211).
- **A step that is cut off goes on in the member.**
  The next pass would [queue](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L247-L273) another scan, and defragment a second member beside [the first](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/maintenance.go#L96-L107).
- A member that is cut off [still lists](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/maintenance.go#L225-L246) an alarm that the others have lifted.
- **A member can run with a smaller quota than its `Etcd` has:** it is full under 90%.
- **The alarm is in every snapshot that is taken under it**, and a restore cannot replay a later change onto that.

## Rejected

- **The builder asks for the snapshot as the condition turns True:** it can pass through `QuorumLost` on the way.
- **The recovery inside the builder or the sampler:** its minutes would hold up a tenant, or all samples.
- **A least time between two recoveries,** as [etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/internal/controller/nospace.go) has it: a tenant that fills up again would stay closed longer.
  Only a defragmentation that failed rests.
- **The leader last:** a member being defragmented votes, and leads on.
- **To wait until nobody deletes:** a deletion can pause.
- **A defragmentation ahead of time:** etcd fills the free pages again.
- **An alert on the alarm:** an etcd that stays full is `LodiaControlPlaneNotReady`.

## Consequences

- An etcd full of objects that nobody deletes stays closed, and [a person decides](../runbooks/etcd-full.md).
  With objects of over 250 kB two fifths have to go by default.
- A single member that is defragmented answers nobody, and `DatastoreReady` can say `QuorumLost`.
- Each member's file crosses the network to the operator.
- Each recovery takes one of the full snapshots that a class keeps.
- **An operator that stops in the middle** costs one more reading and scan, or two members defragmented at once.
  One that stops before the snapshot can forget it, until the class's schedule brings one.
- The disarm lifts every alarm, and [only this one can be raised](etcd-druid-assumptions.md#etcd).

## Code

- `internal/controller/datastore`: `space.go` has the passes and the snapshot, `sample.go` and `latch.go` see that an etcd is full.
- `test/e2e/fulletcd_nightly_test.go` — on kind.
