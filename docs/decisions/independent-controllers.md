# Three controllers share one object and meet only through its status

Decided 2026-10-25.

## Decision

- **One operator runs three controllers over a `ControlPlane`:** [the builder](one-controller-builds-a-control-plane.md), Tenant and Health ([what each looks after](../concepts/controllers.md)).
  Rehearsals, backups, credentials, samples, [a full etcd](free-a-full-etcd.md) and [encryption keys](no-encryption-key-ever-leaves.md) have their own reconcilers.
- **A controller never calls another and never writes another's objects.**
  It reads `spec`, what the others report in `status`, and objects whose names they share.
  It applies what it keeps as rendered server-side under its own field manager, but for [PKI's Secrets](rotations-run-from-secrets.md).
- **Every condition and every field of `status` has one writer.**
  It patches what differs, locked on the version of the copy that it goes over.
  An apply would [remove what it leaves out](https://kubernetes.io/docs/reference/using-api/server-side-apply/#field-management).
  The writers of one object take turns, as does the builder's patch of its finalizer: an event wakes several, and the lock would refuse all but the first.
  Each goes over what the one before it left, since the cache shows that later.
- **A controller that cannot go on says so in a condition, with a reason.**
  It takes up an edit only once the conditions it waits for are True for that edit.
  Until then its own condition goes on describing the generation before ([what a condition says](conditions-report-availability.md)).
  Health is the exception: it waits at most for `AccessReady`, at any generation, and writes its conditions at the object's own.
- **What another owner keeps is neither used nor overwritten.**

## Why

- Each controller has its own queue, so a failure stays where it happened: a tenant whose API does not answer delays no certificate's renewal.
- Conditions are how Kubernetes says that a part is done, and a platform watches them anyway.

## Rejected

- **One controller for all of it:** Tenant and Health call the tenant's API, and one that does not answer would hold up what runs it.
  What makes no such call can share a pass, as in [the builder](one-controller-builds-a-control-plane.md).
- **An operator for each tenant:** strong isolation, for one more pod a tenant.
  [Maintenance windows](upgrades-and-maintenance-windows.md) give most of it.
- **A status written without the lock:** the API server [compares no UID in a patch of a status](https://github.com/kubernetes/apiextensions-apiserver/blob/v0.37.4/pkg/registry/customresource/status_strategy.go#L67-L91).
  So a late one, of the leader before or over a cache that is behind, could land on a new tenant of the name, or undo what is newer.
  A live read before each patch costs a request, and something can still come between.

## Consequences

- A tenant can be half ready for a while, and `status` says which half.
- **A cache can be behind a controller's own last write, and behind that of the leader before it.**
  So [a pass starts from the cache](a-pass-starts-from-the-cache.md) once that holds both.
  A conflict over a `resourceVersion` is no failure: the pass comes back.
- **A write of `status` wakes controllers, each [only for what it reads](a-controller-wakes-for-what-it-reads.md).**
  So a message differs from pass to pass only in an answer that it quotes.
- **The cache holds Lodia's own kinds, Gateways and their routes, and of the rest only what carries Lodia's label**, without the data of Secrets.
  It also holds etcd-druid's StatefulSets, of their spec only the replicas, and with a `discovery.url` the policy on the public documents.
  Of anything else it says that there is none, so a controller reads that uncached.
  Of Pods it holds only those of rehearsals, so a cached list of a component's Pods is empty, without an error.
  A cached read of one more kind starts an informer, which the suites refuse (`ReaderFailOnMissingInformer`).
- No event tells of a change outside the cache.
  So a wait on a Node, a volume claim or somebody else's object looks again by itself within a minute, inside a tenant, too.
- An object under Lodia's name that nobody owns is adopted, but Tenant [adopts none](tenant-resources-by-inventory.md).
  The other exceptions are an `Etcd` and its volumes, which could start a tenant on another's data, the copied keys of a `Backup`, and the Secrets of [a restored tenant](restore-replaces-the-source.md).
  [A component's credential](a-credential-per-component.md) has exceptions of its own.

## Code

- `internal/operator` — manager and cache.
- `api/v1alpha1/names.go`, `internal/contract`, `internal/etcdpage` — shared names.
- `internal/statuswrite`, `internal/ownership` — the writes of `status`, and whose an object is.
- `internal/controller/writers_test.go` — one writer for each condition, and for each field that its run writes.
