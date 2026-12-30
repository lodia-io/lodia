# A controller wakes only for what it reads of its ControlPlane

Decided 2026-12-21.

## Decision

- **Both rehearsals, the recovery of a full etcd, the encryption keys, Tenant, Health and Health's nodes each read their `ControlPlane` through a copy of their own.**
  A pass makes the copy right after the cached read, and decides by it alone, its checks included.
  Only what it writes of `status` goes over the whole object.
  The copy holds the metadata that a pass reads, the whole spec, and of `status` only what the controller reads.
  Tenant's also holds `memberRestore.completionTime`, which only wakes it.
  A field that the copy forgets reads as its zero value, so a test that sets it fails, not a tenant.
- **Its watch wakes it for an update only where two copies differ once cleared.**
  Clearing takes out the `resourceVersion`, the `creationTimestamp`, the finalizers, and each condition's message and `lastTransitionTime`.
  It also takes out a field whose change alone cannot change what the pass does.
  An own field goes too where no pass that changes it leaves its next step to that event.
  Each of Tenant's goes on with what it wrote, or ends with an error, a time to come back, or a wait for another field that wakes it.
  Both rehearsals keep theirs: a pass that does nothing new costs less than a guard no test can hold.
- **An update that keeps the `resourceVersion` wakes these watches:** it is the cache's resync, every 10 hours ([controller-runtime](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/cache/cache.go#L94-L128)).
- The `KubeconfigRequest`s that name a `ControlPlane`, and the Backup reconciler, read it through such a copy too, and filter the watch that maps it by that copy.
  The builder wakes a tenant that replaces another `ControlPlane` only for that one's deletion and new UID (`replacements`).
- componentcredential and etcd's sampler read the `ControlPlane` whole.
  The sampler passes once a minute, and [begins as the others do](a-pass-starts-from-the-cache.md).
  componentcredential keeps its handler, and wakes every credential for a new UID as for a new generation.
- **Of `status`, Health wakes only for its endpoint's API server and for whether `AccessReady` is True, and its nodes for the latter alone.**
  Health counts a failed probe once a pass, so the rest of what it reads waits for its `Period`, and its nodes see `status.kubernetes.version` at theirs.
- **[The builder](one-controller-builds-a-control-plane.md) wakes for every update but one that changes only messages of its own conditions**, and the Backup reconciler does so over its `Backup`.
  A pass that changes nothing sends nothing.
  Such a message quotes an answer, and one that differs at each try would bring the next try at once, past the back-off.
  No pass leaves its next step to it.

## Why

- Unfiltered, every write of a `ControlPlane` by any controller wakes all of these, and each pass works through a tenant's objects.
- Of the fields that the copy holds, the filter misses only what clearing takes out.
  That is chosen by hand, and each controller's test lists what is left.

## Rejected

- **A list of fields in a predicate, apart from the copy that the pass reads:** a field it misses can stop a tenant until the resync.
- **Such a copy for the builder:** it reads nearly every field, so its filter would let nearly every update through, and could still miss one.

## Consequences

- A pass may leave its next step to the event of an object that it watches, or of a field that its `…Wakes` keeps.
  Any other work left undone, as after a conflict, ends with an error or a requeue: another write of the `ControlPlane` may wake nothing.
- **PKI has no period:** a step that waits for a time asks for a pass then (`wakeAt`).
  While `CertificatesReady` is not True PKI asks for one within a minute, since a Secret without Lodia's label brings no event.
- A test cannot wake a controller by a field that it does not read.

## Code

- `internal/wake` — the common part of each copy, what clearing takes out of every one, and the predicates.
- `internal/wake/waketest` — changes one field of a full `ControlPlane` at a time, and says which wake a watch.
- `…Reads` and `…Wakes` beside each controller's `SetupWithManager`, and its test in `wake_internal_test.go`.
- `.claude/rules/watches.md` — the rule for whoever adds a read of the `ControlPlane`.
