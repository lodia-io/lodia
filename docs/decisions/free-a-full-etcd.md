# Lodia frees an etcd that is at its quota

Decided 2026-12-27.

## Decision

- **An etcd that refuses writes at its quota is `DatastoreReady` False, `SpaceExceeded`.**
  The builder reads that from the record in which [the members' controller](lodia-runs-etcd-itself.md) names etcd's alarms.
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
- **A paused or deleted `ControlPlane` is left alone,** but a pass under way goes on.

## Why

- At the quota etcd refuses [every put and new lease](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/quota.go#L38-L91).
  A delete frees pages inside the file, only a defragmentation makes it smaller, and nothing in etcd lifts the alarm.
- **Large objects leave the file no room in memory:** etcd keeps its last thousand requests there, [as its flag says](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L2146-L2164), each with its object.
  Each compaction and delete then waits for the disk, [page by page](https://github.com/etcd-io/bbolt/blob/v1.5.1/bolt_unix.go#L62-L67).
  Requests that change nothing push those out, and 15,000 are more than enough (`todo.md`).
- **A defragmentation holds what it copies at a time up to three times,** as [pages](https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go#L1164-L1174) and as [copies](https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go#L503-L506).
  A member without that memory is killed.
- **The first try goes by the average object,** since only a read of all tells more: large ones that lie together can kill a member.
  Its pod [says so](https://kubernetes.io/docs/tasks/configure-pod-container/assign-memory-resource/#exceed-a-container-s-memory-limit) until it is replaced.
- **A step that is cut off goes on in the member.**
  The next pass would [queue](https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/mvcc/kvstore.go#L244-L270) another scan, and defragment a second member beside [the first](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/maintenance.go#L119-L130).

## Rejected

- **A least time between two recoveries,** as [etcd-operator](https://github.com/etcd-io/etcd-operator/blob/v0.3.0/internal/controller/nospace.go) has it: a tenant that fills up again waits longer.
- **The leader last:** a member being defragmented votes, and leads on.
- **An alert on the alarm:** an etcd that stays full is `LodiaControlPlaneNotReady`.

## Consequences

- An etcd full of objects that nobody deletes stays closed, and [a person decides](../runbooks/etcd-full.md).
- A single member that is defragmented answers nobody, and `DatastoreReady` can say `QuorumLost`.
- **An operator that stops in the middle** costs one more reading and scan, one more try, or two members defragmented at once.
- **An operator whose node is lost while a file is read** leaves that member with it for [a quarter of an hour](https://docs.kernel.org/networking/ip-sysctl.html), or until its pod is deleted.
  A single one may be silent as long.
- **A member whose compaction hangs** holds the others up for at most ten minutes a look.
- **An etcd without a memory limit** is tried again after each rest, whatever it holds.
- The disarm lifts every alarm, and only this one can be raised.
  etcd raises the one for corruption in checks that it makes [with a period](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L2258-L2262) or [a feature](https://github.com/etcd-io/etcd/blob/v3.7.5/server/features/etcd_features.go#L92) that Lodia leaves off.
  The check at its start that Lodia turns on [ends etcd and raises none](https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/etcd.go#L267-L279).

## Code

- `internal/etcd/members` — the record of the alarms.
- `internal/controller/datastore/space.go` — the recovery, and `EtcdMemory`, which reads the members' limits and whether memory killed one.
- `test/e2e/fulletcd_nightly_test.go` — on kind.
