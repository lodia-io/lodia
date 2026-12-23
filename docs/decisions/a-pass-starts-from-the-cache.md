# A pass begins once the cache holds what its controller has seen past it, and sends only what changes

Decided 2026-12-22.

## Decision

- **A pass over a `ControlPlane` begins once the cache holds everything that its controller has written or read live for that tenant.**
  From then on the pass decides by the cache, but for [the builder's status](one-controller-builds-a-control-plane.md).
  Until then it is put off by 100 ms, and after ten seconds each try is an error that names the kind.
- **The record is one version for each kind:** the highest seen past the cache, to which the kind's informer has to come.
  Versions of one resource compare from Kubernetes v1.35, the oldest management cluster that Lodia supports ([KEP-5504](https://github.com/kubernetes/enhancements/tree/3748c7b6ccfa4bc0e23fd5240897b7f2630a104e/keps/sig-api-machinery/5504-comparable-resource-version)).
- **An object that the cache does not take does not count**, since no event would tell of it: a Secret without Lodia's label, a component's Pod.
- **The record goes by the tenant's name, not its UID**, so a new tenant waits for what was seen of the one before it.
- **A write without an answer may have landed.**
  The next pass reads that object live first, and waits for the version it finds.
- **A write that conflicted holds the next pass while the cached copy is the one it was locked on, or older.**
- **A new process lists the metadata of each of these kinds once, live, when it leads.**
  No pass begins before the cache holds all that the list has found.
- A live read stays only where no cache holds the object, where two watches must agree, or right before something irreversible.
- **An apply that would change nothing is not sent.**
  Lodia remembers a SHA-256 of what its last apply sent, and what that left: the UID, the generation, and Lodia's own entry in `managedFields` with its time.
  While the cached object agrees, it counts as applied.
  Tenant, with no cache of a cluster's objects, looks at each live.
- **Instead of `managedFields` the cache keeps a digest of each such entry.**
- **Nothing is remembered of a write that was refused or got no answer, nor of a merge patch.**
  After a start each object is applied once.

## Why

- An event of one object wakes a pass while the watch of another is still behind.
  It would take back what the one before has written.
- A live look costs a request for each object in every pass.
- Kubernetes' own controllers of StatefulSets, DaemonSets, Jobs and ReplicaSets wait for their cache too ([KEP-5647](https://kep.k8s.io/5647)).
- A field whose value another manager changes [leaves Lodia's entry](https://github.com/kubernetes-sigs/structured-merge-diff/blob/v6.4.2/merge/update.go#L131-L147), and an apply that changes something [moves its time](https://github.com/kubernetes/apimachinery/blob/v0.37.4/pkg/util/managedfields/internal/managedfieldsupdater.go#L75-L80).
  So an edit by hand is written over.

## Rejected

- **controller-runtime's `EnableReadYourWritesConsistency`:** a write holds up only reads of the same representation ([consistency.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/client/consistency.go#L346-L382)).
  Lodia writes Secrets and ConfigMaps whole, and caches only their metadata.
  It knows neither a write without an answer nor the leader before.
- **A live read of each `ControlPlane` at the start:** the lists are a few requests a kind, not one a tenant.
- **A wait for the version of the list itself:** a quiet kind comes to it only with its next event or bookmark.
- **A memory by `resourceVersion`:** every write of a Deployment's status moves it.
- **A clock:** it sends what stands already, and leaves an edit standing until it strikes.

## Consequences

- A delete names the UID, so nothing waits for it, and what was remembered of the object goes with it.
- A kind whose watch is stuck holds up the tenants whose objects of it have changed, and at a start all ([`LodiaCacheBehind`](../operate/alerts.md#lodiacachebehind)).
- A policy or webhook that would refuse or change an object as it stands is met only with its next change.
- What a former leader writes after that list counts only once the watch shows it, so one rollout or copy too many can start.
- An entry's time is in seconds, so a former leader's write in the same second stays unseen where it moves no generation.

## Code

- `internal/consistency` — the record, and the client and the reader that keep it.
- `internal/objectwrite`, and for Tenant `internal/controller/tenant/written.go` — what is remembered of an apply.
- `internal/operator` — `Kinds`, each controller's record, and what the cache keeps.
- `test/fleet/lag_test.go` — every controller on a cache that is a second behind.
