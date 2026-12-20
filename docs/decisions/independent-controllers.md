# Six controllers share one object and meet only through its conditions

Decided 2026-10-25.

## Decision

- **One operator runs six controllers, and each of them watches `ControlPlane`:** PKI, Datastore, Workloads, Tenant, Health and Lifecycle ([what each looks after](../concepts/controllers.md)).
- **A controller never calls another and never writes another's objects.**
  It reads `spec`, what the others report in `status`, and objects whose names they share.
  It writes its own with server-side apply, under a field manager of its own.
- **Every condition and every field of `status` has one writer.**
- **A controller that cannot go on says so in a condition, with a reason.**
  It takes up an edit only once the conditions it waits for are True for that edit.
  Until then its own condition goes on describing the generation before ([what a condition says](conditions-report-availability.md)).
  Health is the exception: it waits for `AccessReady` at any generation, and writes its conditions at the object's own.
- **What another owner keeps is neither used nor overwritten.**

## Why

- Each controller has a queue of its own, so a failure stays where it happened: an etcd that is down delays no renewal of a certificate.
- Conditions are how Kubernetes says that a part is done, and a platform watches them anyway.
- Each has a field manager of its own, so `managedFields` show who wrote what, and six writers never conflict over a field.

## Rejected

- **One reconcile that runs every step in order:** a step that fails or hangs stops the rest, and the function grows without end.
- **An operator for each tenant:** strong isolation, for one more pod a tenant.
  [Maintenance windows](upgrades-and-maintenance-windows.md) give most of it.
- **controller-runtime's `EnableReadYourWritesConsistency` in place of the live reads below:** it starts an informer for every kind that is written ([consistency.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/client/consistency.go#L124-L143)).
  And it knows only the client's own writes: not those of the leader before it, nor that an object of the same name is a new one.

## Consequences

- A tenant can be half ready for a while, and `status` says which half.
- **A cache can be behind a controller's own last write, and behind that of the leader before it.**
  A controller that decides from its own status therefore reads it live at the start of a pass.
  The same read shows whether the object is still the one that the cache holds, and not a new one of its name.
  Every other write of the pass relies on that.
  Lifecycle and Health read it live only before they write or keep something.
- **Every write of `status` wakes four of the six.**
  So a message holds nothing that differs from pass to pass, such as the time, and a pass that changes nothing writes nothing.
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
- `api/v1alpha1/names.go`, `internal/contract` — the names that they share, those that an importer may rely on in the first.
- `internal/live`, `internal/statusapply`, `internal/ownership` — the live reads, the writes of `status`, and whose an object is.
- `internal/controller/writers_test.go` — one writer for each condition, and for each field that its run writes.
  Eight of the fields it never sees written, such as `nodes`.
- `test/fleet/lag_test.go` — every controller on a cache whose `ControlPlane`s are a second behind.
