# Lodia frees an etcd that is at its quota

Decided 2026-12-27.

## Decision

- **An etcd that refuses writes at its quota is `DatastoreReady` False, `SpaceExceeded`.**
- **A reconciler of its own frees it, in passes ten seconds apart while that reason stands**:
    1. It reads the status of each voting member; one that names no leader counts as silent.
    2. Before a member's first compaction, and after a failed one, it sends 15,000 requests that change nothing, and has that member read its file for a snapshot that nobody keeps.
    3. It has them compact to the newest revision, and waits for each.
    4. It defragments, one by one, each member whose file has 90% of the quota, or a tenth of it free.
    5. It lifts the alarm, unless a member stays with a file of 90%.
- **A defragmentation waits for a later pass while:**
    - 90% of the quota is in use.
    - More than 256 MiB go from pass to pass, and more than that stay.
    - The 10,000 average objects that it copies at a time take over three tenths of the members' memory limit.
    - Memory has killed a member since the etcd closed, and all that is in use takes more.
    - One failed, for ten minutes, or until a tenth of the quota has gone and every member compacts.
- **A quorum is enough:** a member that fails step 1 or 3 is left out, and one that reads its file slower than a quorum gets twice as long.
- **A step that goes through a file has ten minutes.**
- **The next pass that finds the etcd open asks for a full snapshot, until one is taken.**
- **A paused or deleted `ControlPlane` is left alone,** but a pass under way goes on.

## Why

- At the quota etcd refuses [every put and new lease](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/quota.go#L36-L90).
  A delete frees pages inside the file, only a defragmentation makes it smaller, and nothing in etcd lifts the alarm.
- **Large objects leave the file no room in memory:** etcd keeps its last [10,000 to 15,000 requests](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/server.go#L78-L83) there.
  Each compaction and delete then waits for the disk, [page by page](https://github.com/etcd-io/bbolt/blob/v1.3.12/bolt_unix.go#L60-L65).
- **A defragmentation holds what it copies at a time up to three times,** as [pages](https://github.com/etcd-io/bbolt/blob/v1.3.12/db.go#L1112-L1121) and as [copies](https://github.com/etcd-io/bbolt/blob/v1.3.12/db.go#L461-L464).
  A member without that memory is killed.
- **The first try goes by the average object,** since only a read of all tells more: large ones that lie together can kill a member.
  Its pod [says so](https://kubernetes.io/docs/tasks/configure-pod-container/assign-memory-resource/#exceed-a-container-s-memory-limit) until it is replaced.
- **A step that is cut off goes on in the member.**
  The next pass would [queue](https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/kvstore.go#L247-L273) another scan, and defragment a second member beside [the first](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/v3rpc/maintenance.go#L96-L107).
- **The alarm is in every snapshot taken under it**, and a restore cannot replay a later change onto that.

## Rejected

- **The builder asks for the snapshot as the condition turns True:** it can pass through `QuorumLost` on the way.
- **A least time between two recoveries,** as [etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/internal/controller/nospace.go) has it: a tenant that fills up again waits longer.
- **The leader last:** a member being defragmented votes, and leads on.
- **An alert on the alarm:** an etcd that stays full is `LodiaControlPlaneNotReady`.

## Consequences

- An etcd full of objects that nobody deletes stays closed, and [a person decides](../runbooks/etcd-full.md).
- A single member that is defragmented answers nobody, and `DatastoreReady` can say `QuorumLost`.
- Each recovery takes one of the full snapshots that a class keeps.
- **An operator that stops in the middle** costs one more reading and scan, or two members defragmented at once.
  One that stops before the snapshot can forget it, until the schedule brings one.
- **An operator whose node is lost while a file is read** leaves that member with it for [a quarter of an hour](https://docs.kernel.org/networking/ip-sysctl.html), or until its pod is deleted.
  A single one may be silent for as long.
- **A member whose compaction hangs** holds the others up for ten minutes at most in each look.
- **An etcd without a memory limit** is tried again after the rest, whatever it holds: nothing else tells whether its node has the memory.
- The disarm lifts every alarm, and [only this one can be raised](etcd-druid-assumptions.md#etcd).

## Code

- `internal/controller/datastore`: `sample.go` and `latch.go` see that an etcd is full, `space.go` frees it.
- `internal/etcddruid`: `EtcdMemory` reads the pods.
- `test/e2e/fulletcd_nightly_test.go` — on kind.
