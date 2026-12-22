# Six controllers share one object and meet only through its conditions

Decided 2026-10-25.

## Decision

- **One operator runs six controllers, and each of them watches `ControlPlane`:** PKI, Datastore, Workloads, Tenant, Health and Lifecycle ([what each looks after](../concepts/controllers.md)).
- **A controller never calls another and never writes another's objects.**
  It reads `spec`, what the others report in `status`, and objects whose names they share.
  It writes its own with server-side apply, under its own field manager.
- **Every condition and every field of `status` has one writer.**
  It patches what differs, locked on the version of the copy that it read.
  An apply would [remove what it leaves out](https://kubernetes.io/docs/reference/using-api/server-side-apply/#field-management).
  The writers of one object take turns: an event wakes several, and the lock would refuse all but the first.
- **A controller that cannot go on says so in a condition, with a reason.**
  It takes up an edit only once the conditions it waits for are True for that edit.
  Until then its own condition goes on describing the generation before ([what a condition says](conditions-report-availability.md)).
  Health is the exception: it waits for `AccessReady` at any generation, and writes its conditions at the object's own.
- **What another owner keeps is neither used nor overwritten.**

## Why

- Each controller has a queue of its own, so a failure stays where it happened: an etcd that is down delays no renewal of a certificate.
- Conditions are how Kubernetes says that a part is done, and a platform watches them anyway.
- `managedFields` show who wrote what.

## Rejected

- **One reconcile that runs every step in order:** a step that fails or hangs stops the rest, and the function grows without end.
- **An operator for each tenant:** strong isolation, for one more pod a tenant.
  [Maintenance windows](upgrades-and-maintenance-windows.md) give most of it.
- **controller-runtime's `EnableReadYourWritesConsistency` in place of the record below:** it starts an informer for each kind written ([consistency.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/client/consistency.go#L346-L382)).
  It knows neither a previous leader's writes nor a recreated object.

## Consequences

- A tenant can be half ready for a while, and `status` says which half.
- **A cache can be behind a controller's own last write, and behind that of the leader before it.**
  So a controller keeps the version its last write left in each `ControlPlane`, and decides from the cache once it holds that version.
  Versions of one resource compare from Kubernetes v1.35, the oldest management cluster Lodia supports ([KEP-5504](https://github.com/kubernetes/enhancements/tree/3748c7b6ccfa4bc0e23fd5240897b7f2630a104e/keps/sig-api-machinery/5504-comparable-resource-version)).
  Without a record of the UID, as after a start, it takes the live version.
  While the object is being deleted or has no finalizer, it checks the UID live.
  A write that conflicts is no failure: the pass comes back.
- **A write of `status` wakes Lifecycle, the others [only for what they read](a-controller-wakes-for-what-it-reads.md).**
  So a message holds nothing that differs from pass to pass.
- **The cache holds Lodia's own kinds, Gateways and their routes, and of the rest only what carries Lodia's label**, without the data of Secrets.
  It also holds etcd-druid's StatefulSets, by metadata, and with a `discovery.url` the policy on the public documents.
  Of anything else it says that there is none, so a controller reads that uncached.
  Of Pods it holds only those of rehearsals, so a cached list of a component's Pods is empty, without an error.
  A cached read of one more kind starts an informer, which the suites refuse (`ReaderFailOnMissingInformer`).
- No event tells of a change outside the cache.
  So a wait on a Node, a volume claim or somebody else's object looks again by itself, within a minute, and inside a tenant within ten.
- An object under Lodia's name that nobody owns is adopted, but Tenant [adopts none](tenant-resources-by-inventory.md).
  The other exceptions are an `Etcd` and its volumes, which could start a tenant on another's data, the copied keys of a `Backup`, and the Secrets of [a restored tenant](restore-replaces-the-source.md).
  [A component's credential](a-credential-per-component.md) has exceptions of its own.

## Code

- `internal/operator` — the manager, its cache and the controllers.
- `api/v1alpha1/names.go`, `internal/contract` — the names they share.
- `internal/consistency`, `internal/statuswrite`, `internal/ownership` — the record of each controller's writes, the writes of `status`, and whose an object is.
- `internal/controller/writers_test.go` — one writer for each condition, and for each field that its run writes.
- `test/fleet/lag_test.go` — every controller on a cache whose `ControlPlane`s are a second behind.
