# A controller wakes only for what it reads of its ControlPlane

Decided 2026-12-21.

## Decision

- **PKI, the Datastore, the rehearsal of backups, rehearsal, Tenant, Health and Health's nodes each read their `ControlPlane` through a copy of their own.**
  A pass makes the copy right after the cached read, and decides by it alone, its checks included.
  Only what it writes of `status` goes over the whole object, as it was read.
  The copy holds the metadata that a pass reads, the whole spec, and of `status` only what the controller reads.
  Tenant's also holds `components.apiServer.memberRestoreDetectionTime`, which only wakes it.
  A field that the copy forgets reads as its zero value, so a test that sets it fails, not a tenant.
- **Its watch wakes it for an update only where two copies differ once cleared.**
  Clearing takes out the `resourceVersion`, the `creationTimestamp`, every finalizer but the Datastore's own in its copy, and each condition's message and `lastTransitionTime`.
  It also takes out a field whose change alone cannot change what the pass does.
  Such is an own field that the next pass only writes back, and in rehearsal `status.memberRestore`.
  An own field that decides the next pass wakes it, even where that pass then does nothing new: that costs less than a guard no test can hold.
- **An update that keeps the `resourceVersion` wakes these watches:** it is the cache's resync, every 10 hours ([controller-runtime](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/cache/cache.go#L94-L128)).
- The `KubeconfigRequest`s that name a `ControlPlane`, and the Backup reconciler, read it through such a copy too, and filter the watch that maps it by that copy.
  The builder wakes a tenant that replaces another `ControlPlane` only for that one's deletion and new UID (`replacements`).
- componentcredential and the Datastore's sampler read the `ControlPlane` whole.
  componentcredential keeps its handler, and wakes every credential for a new UID as for a new generation.
- **Of `status`, Health wakes only for its endpoint's API server and for whether `AccessReady` is True, and its nodes for the latter alone.**
  Health counts a failed probe once a pass, so the rest of what it reads waits for its `Period`, and its nodes see `status.kubernetes.version` at theirs.
- **[The builder](one-controller-builds-a-control-plane.md) has no filter:** it reads nearly everything, and a pass that changes nothing sends nothing.

## Why

- Unfiltered, every write of a `ControlPlane` by any controller wakes PKI, the Datastore and rehearsal.
  Each of their passes works through a tenant's objects, and some ask the API server: PKI for the tenant's Secrets, and the Datastore for its volume claims.
- Of the fields that the copy holds, the filter misses only what clearing takes out, and a field the copy forgets reads as zero in the pass too.
  What clearing takes out is chosen by hand, and each controller's test lists what is left.

## Rejected

- **A list of fields in a predicate, apart from the copy that the pass reads:** Tenant's missed its own `status.addons`, and none compared the UID.
  A field it misses can stop a tenant until the resync, 10 hours later.
- **A filter for the builder:** it reads nearly every field, so the filter would let nearly every update through, and could still miss one.

## Consequences

- A pass may leave its next step to the event of an object that it watches, or of a field that its `…Wakes` keeps.
  Any other work left undone, as after a conflict, ends with an error or a requeue: another write of the `ControlPlane` may wake nothing.
- **PKI has no period:** a step of its that waits for a time asks for a pass at that time (`wakeAt`), or it waits for the resync.
  While `CertificatesReady` is not True PKI looks again within a minute, since a Secret without Lodia's label brings no event.
- A test cannot wake a controller by writing a field that the controller does not read, such as an annotation of its own.

## Code

- `internal/wake` — the common part of each copy, what clearing takes out of every one, and the predicate.
- `internal/wake/waketest` — changes one field of a full `ControlPlane` at a time, and says which ones wake a watch.
- `…Reads` and `…Wakes` beside each controller's `SetupWithManager`, and its test in `wake_internal_test.go`.
- `.claude/rules/watches.md` — the rule for whoever adds a read of the `ControlPlane`.
