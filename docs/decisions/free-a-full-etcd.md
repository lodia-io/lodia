# Lodia frees an etcd that is at its quota

Decided 2026-12-27.

## Decision

- **An etcd that refuses writes at its quota is `DatastoreReady` False, `SpaceExceeded`.**
  It serves all the same, and the control plane's Deployments are rolled as before.
- **A reconciler of its own frees it, in passes ten seconds apart while that reason stands.**
  A pass does this:
    1. It reads the status of each voting member; one that names no leader is cut off, and counts as silent.
    2. It has them compact to the newest revision, all at once, and waits until each has ended.
    3. It defragments a member whose file has 90% of the quota, or a tenth of the quota free in it, unless 90% is in use.
    4. It lifts the alarm, unless 90% is in use in a member.
- **A quorum is enough:** a member that fails one of the first two steps is left out of the next ones.
- **No pass needs what an earlier one knew.**
  etcd holds the alarm, the sizes and the compacted revision, so a step may be cut off, or done twice.
- **The next pass that finds the etcd open asks for a full snapshot, until one is taken.**
  It does so whatever `DatastoreReady` says by then, but not without a store, nor in a restore, which ends with one of its own.
- **A paused `ControlPlane` and one that is being deleted are left alone.**

## Why

- At the quota etcd refuses [every put and every new lease](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/quota.go#L36-L90).
  A delete frees pages inside the file, but only a defragmentation makes the file smaller, and nothing in etcd lifts the alarm.
- The edit that ends a flood of Events is one of `spec`, so it has to reach the API server.
- **A defragmentation during a compaction copies what is about to go**, and the member answers nobody meanwhile.
  A member asked at its own address answers only [after its own compactions](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L204-L211).
  Lodia waits ten seconds: a longer one [goes on in the member](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L247-L273), and the next pass asks again.
- A member that was away arms the alarm again if its file is at the quota, and a later pass frees that one.
  One that is cut off [still lists](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/maintenance.go#L225-L246) an alarm that the others have lifted.
- **A member can run with an older, smaller quota than its `Etcd` has:** it is full under 90%, and arms the alarm again.
- **The alarm is in every snapshot that is taken under it**, and a restore cannot replay a later change onto that.
  An older snapshot replays the flood into the same quota.

## Rejected

- **The builder asks for the snapshot as the condition turns True:** the condition can pass through `QuorumLost` on the way.
- **The recovery inside the builder or the sampler:** a tenant would wait for a compaction of minutes, or the samples of all would.
- **A least time between two recoveries,** as [etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/internal/controller/nospace.go) has it: a tenant that fills up again would only stay closed for longer.
- **The leader last:** a member that is being defragmented votes, and leads on.
- **A defragmentation ahead of time:** etcd fills the free pages of its file again.
- **An alert on the alarm:** it would wake somebody for what Lodia mends.
  An etcd that stays full is `LodiaControlPlaneNotReady`, and one that fills up every few minutes, not every quarter-hour, `LodiaEtcdSpaceNearQuota`.

## Consequences

- An etcd full of objects that nobody deletes stays closed, and [a person decides](../runbooks/etcd-full.md).
- A single member answers nobody while it is defragmented, and `DatastoreReady` can say `QuorumLost` for that long.
- **Each recovery takes one of the full snapshots that a class keeps,** so an etcd that fills up again and again pushes the older days out.
  There is no least time between two: until the next one, the newest set may not restore, which is worse.
- **An operator that restarts after the condition has turned, but before the snapshot, forgets it.**
  The next one on the class's schedule mends that.
- The disarm lifts every alarm, and [only this one can be raised](etcd-druid-assumptions.md#etcd).

## Code

- `internal/controller/datastore/space.go` — the passes and the snapshot.
- `internal/controller/datastore/sample.go`, `latch.go`, and `Build` in `datastore.go` — who sees that an etcd is full, and who writes it.
- `TestAFullEtcdTakesWritesAgain` in `test/e2e/fulletcd_nightly_test.go` — on kind.
