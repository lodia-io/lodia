# Lodia frees an etcd that is at its quota

Decided 2026-12-27.

## Decision

- **An etcd that refuses writes at its quota is `DatastoreReady` False, `SpaceExceeded`.**
  It serves all the same, and the Deployments are rolled as before.
- **A reconciler of its own frees it, in passes ten seconds apart while that reason stands**:
    1. It reads the status of each voting member; one that names no leader is cut off, and counts as silent.
    2. It has them compact to the newest revision, and waits until each has ended.
    3. It defragments, one after another, each member whose file has 90% of the quota, or a tenth of the quota free in it, unless 90% is in use.
    4. It lifts the alarm, unless a member has 90% in use.
- **A quorum is enough:** a member that fails one of the first two steps is left out of the next ones.
- **A pass has no limit, but its steps have.**
  A compaction and a defragmentation get ten minutes each, for a member whose disk hangs, and one that answers no ping is given up after 40 seconds.
- **No pass needs what an earlier one knew:** etcd holds the alarm, the sizes and the compacted revision.
- **The next pass that finds the etcd open asks for a full snapshot, until one is taken,** whatever `DatastoreReady` says by then.
  A restore ends with one of its own.
- **A paused `ControlPlane` and one that is being deleted are left alone,** but a pass under way ends what it began.

## Why

- At the quota etcd refuses [every put and every new lease](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/quota.go#L36-L90).
  A delete frees pages inside the file, only a defragmentation makes it smaller, and nothing in etcd lifts the alarm.
- The edit that ends a flood of Events is one of `spec`, and has to reach the API server.
- **A defragmentation during a compaction copies what is about to go**, and the member answers nobody meanwhile.
  A member asked at its own address answers only [after its own compactions](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L204-L211).
- **A step that is cut off goes on in the member.**
  While anything is deleted, the next pass would ask for a newer revision, for which etcd [queues](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L247-L273) another scan of all keys.
  And it would defragment a second member beside [the first](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/maintenance.go#L96-L107).
- A member that was away arms the alarm again if its file is at the quota, and a later pass frees it.
  One that is cut off [still lists](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/maintenance.go#L225-L246) an alarm that the others have lifted.
- **A member can run with an older, smaller quota than its `Etcd` has:** it is full under 90%, and arms the alarm again.
- **The alarm is in every snapshot that is taken under it**, and a restore cannot replay a later change onto that.

## Rejected

- **The builder asks for the snapshot as the condition turns True:** the condition can pass through `QuorumLost` on the way.
- **The recovery inside the builder or the sampler:** a tenant would wait for a compaction of minutes, or the samples of all would.
- **A least time between two recoveries,** as [etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/internal/controller/nospace.go) has it: a tenant that fills up again would stay closed for longer.
- **The leader last:** a member being defragmented votes, and leads on.
- **A defragmentation ahead of time:** etcd fills the free pages of its file again.
- **An alert on the alarm:** it would wake somebody for what Lodia mends.
  An etcd that stays full is `LodiaControlPlaneNotReady`.

## Consequences

- An etcd full of objects that nobody deletes stays closed, and [a person decides](../runbooks/etcd-full.md).
- A single member answers nobody while it is defragmented, and `DatastoreReady` can say `QuorumLost`.
- **Each recovery takes one of the full snapshots that a class keeps,** so an etcd that fills up often pushes older days out.
- **An operator that stops in the middle** costs one more scan, or two members defragmented at once.
  One that stops between the recovery and its snapshot can forget it: the next one on the class's schedule mends that.
- The disarm lifts every alarm, and [only this one can be raised](etcd-druid-assumptions.md#etcd).

## Code

- `internal/controller/datastore/space.go` — the passes and the snapshot.
- `internal/controller/datastore/sample.go`, `latch.go`, and `Build` in `datastore.go` — who sees that an etcd is full, and who writes it.
- `TestAFullEtcdTakesWritesAgain` in `test/e2e/fulletcd_nightly_test.go` — on kind.
