# Lodia frees an etcd that is at its quota

Decided 2026-12-27.

## Decision

- **An etcd that refuses writes at its quota is `DatastoreReady` False, `SpaceExceeded`.**
  It serves all the same: the Deployments of the control plane are written and rolled as before.
- **A reconciler of its own frees it, in passes ten seconds apart while that reason stands.**
  A pass does this:
    1. It reads the status of each voting member, and ends if no quorum answers.
    2. It compacts each member that answered to the newest revision, and waits until that member has ended.
    3. It defragments a member whose file still has 90% of the quota, unless that much is in use.
    4. It lifts the alarm, unless a member stayed above 90%.
- **No pass needs what an earlier one knew.**
  etcd holds the alarm, the sizes and the compacted revision, so a step may be cut off, or done twice.
- **After the recovery it asks for a full snapshot, until one is taken.**
  It owes that from the moment that a pass finds the etcd full, whatever `DatastoreReady` says later.
  Without a store it owes none, nor in a restore, which ends with a full snapshot of its own.
- **A paused `ControlPlane` and one that is being deleted are left alone.**

## Why

- At the quota etcd refuses [every put and every new lease](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/quota.go#L36-L93).
  A delete frees pages inside the file, but only a defragmentation makes the file smaller, and nothing in etcd lifts the alarm.
  So a cluster stays closed after all that filled it is gone.
- `Ready` blamed the controller manager, which cannot renew its Lease in a full etcd.
- The edit that ends a flood of Events is one of `spec`, so it has to reach the API server.
- **A defragmentation in the middle of a compaction copies what is about to go**, and the member answers nobody for that long.
  A member asked at its own address answers only [after its own compactions](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L204-L211).
  It gives up on a long one after [seven seconds](https://github.com/etcd-io/etcd/blob/v3.5.27/server/config/config.go#L311-L315), and the compaction goes on, so the next pass asks again.
- **A quorum is enough to write.**
  A member that was away arms the alarm again if its file is at the quota, and a later pass frees that one.
- **The alarm is in every snapshot that is taken under it**, and a restore cannot replay a later change onto that.
  An older snapshot replays the flood into the same quota.

## Rejected

- **The builder asks for the snapshot as the condition turns True:** the condition can pass through `QuorumLost` on the way.
  etcd-druid also [rejects a task](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/controller/etcdopstask/reconcile_task.go#L101-L117) beside another one, and one for an `Etcd` that is not `Ready`.
- **The recovery inside the builder or the sampler:** a tenant would wait for a compaction of minutes, or the samples of all would.
- **A least time between two recoveries,** as [etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/internal/controller/nospace.go) has it: that one does not wait for its compaction.
  Here a tenant that fills up again would only stay closed for longer.
- **The leader last:** a member that is being defragmented votes, and leads on.
- **A defragmentation ahead of time:** etcd fills the free pages of its file again.
- **A phase, a count or a time in `status`:** etcd knows all of it.
- **An alert on the alarm:** it would wake somebody for what Lodia mends.
  An etcd that stays full is `LodiaControlPlaneNotReady`, and one that fills up again and again `LodiaEtcdSpaceNearQuota`.

## Consequences

- An etcd full of objects that nobody deletes stays closed, and [a person decides](../runbooks/etcd-full.md).
- A watch or a paged list that is behind begins anew.
- A single member answers nobody while it is defragmented, and `DatastoreReady` can say `QuorumLost` for that long.
- **An operator that restarts after the condition has turned, and before the snapshot is taken, forgets it.**
  The next one on the class's schedule mends that, a day later by default.
- The disarm lifts every alarm, and [only this one can be raised](etcd-druid-assumptions.md#etcd).

## Code

- `internal/controller/datastore/space.go` — the passes and the snapshot, held by `space_test.go` on real members.
- `internal/controller/datastore/sample.go`, `latch.go` — who sees that an etcd is full, and `Build` in `datastore.go`, who writes it.
- `TestAFullEtcdTakesWritesAgain` in `test/e2e/fulletcd_nightly_test.go` — all of it on kind.
