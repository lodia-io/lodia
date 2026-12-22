# A pass begins once the cache holds what its controller has seen past it

Decided 2026-12-22.

## Decision

- **A pass over a `ControlPlane` begins once the cache holds everything that its controller has written or read live for that tenant.**
  From then on the cache is what the pass decides by.
  Until then the pass is put off by 100 ms, and after ten seconds the log names the kind that it waits for.
- **The record is one version for each kind:** the highest that the controller has seen past the cache.
  The kind's informer has to come to it.
  Versions of one resource compare from Kubernetes v1.35, the oldest management cluster that Lodia supports ([KEP-5504](https://github.com/kubernetes/enhancements/tree/3748c7b6ccfa4bc0e23fd5240897b7f2630a104e/keps/sig-api-machinery/5504-comparable-resource-version)).
- **An object that the cache does not take does not count**, since no event would tell of it: a Secret without Lodia's label, a component's Pod.
- **The record goes by the tenant's name, not its UID.**
  So a new tenant waits for what the controller has seen of the one before it.
- **A write without an answer may have landed.**
  The next pass reads that object live first, and waits for the version it finds.
- **A write that conflicted holds the next pass while the cached copy is the one that it was locked on, or an older one.**
- **A new process lists the metadata of each of these kinds once, live, when it leads.**
  No pass begins before the cache holds all that the list has found, the last writes of the leader before included.
- A live read stays only where no cache holds the object, where two watches have to agree, or right before something that cannot be undone.

## Why

- An event of one object wakes a pass while the watch of another is still behind.
  Such a pass would take back what the one before has written.
- A live look at each object before each decision costs a request for each of them, in every pass of every tenant.
- Kubernetes' own controllers of StatefulSets, DaemonSets, Jobs and ReplicaSets do the same ([KEP-5647](https://kep.k8s.io/5647)).

## Rejected

- **controller-runtime's `EnableReadYourWritesConsistency`:** a write holds up only reads of the same representation ([consistency.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/client/consistency.go#L346-L382)).
  Lodia writes Secrets and ConfigMaps whole, and caches only their metadata.
  It knows neither a write without an answer nor the leader before.
- **A live read of each `ControlPlane` in the first pass of each controller:** a start would cost a request for each tenant and controller.
  The lists are a few for each kind.
- **A wait for the version of the list itself:** a quiet kind comes to it only with its next event or bookmark, and would hold up every tenant until then.

## Consequences

- A delete leaves nothing to wait for.
  It names the UID, so a second one finds nothing.
- A kind whose watch is stuck holds up the tenants whose objects of it have changed, and at a start all of them.
- An edit by somebody else can still come between the copy and the write, so a write of `status` is locked on the version of its copy.
- Each new kind that a controller writes and watches goes into `operator.Kinds`.

## Code

- `internal/consistency` — the record, and the client and the reader that keep it.
- `internal/operator` — `Kinds`, and the record of each controller.
- `internal/testenv` — caches that are behind, for the tests.
- `test/fleet/lag_test.go` — every controller on a cache that is a second behind.
