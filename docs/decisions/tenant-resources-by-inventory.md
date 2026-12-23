# Objects inside a tenant are compared on a timer, applied where they differ, and pruned by an inventory

Decided 2026-10-25.

## Decision

- **Tenant looks at its objects when something that they are rendered from changes, and every ten minutes, and applies those that differ.**
  An object differs when it is not as [the last apply of the same content](a-pass-starts-from-the-cache.md) left it.
  Lodia opens no watch in a tenant.
  A new certificate or CA alone brings no pass, since Tenant watches none of those Secrets: the next pass takes it up.
- **What was refused or got no answer goes last in the next pass**, in the order in which it failed.
  A workload whose pods read a ConfigMap only as they start waits behind it, and is left as it is while the ConfigMap is refused.
  Those are kube-proxy, which [does not notice a new version of a mounted file](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-proxy/app/options.go#L294-L313), and [the konnectivity agents](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.35.0/cmd/agent/app/server.go#L146-L166).
- **An inventory names what Lodia applied:** the ConfigMap `kube-system/lodia-inventory`.
  What it names and the render no longer holds is deleted.
- **Another owner's object is neither taken over nor deleted.**
  `managedFields` tell it apart: an object is Lodia's only if `lodia/tenant` applied it.
  That counts only before Lodia's first apply: what takes the place of an object in the inventory is written over.
- **Lodia applies only the fields that it renders.**
  Labels and annotations that a tenant's own tools add stay.

## Why

- With informers, a thousand tenants would mean a thousand watches, caches and reconnect storms, for objects that seldom change.
- A cluster's webhooks are called for each write, also for one that changes nothing.
  One that hangs holds each write for its whole timeout, and a pass has a minute.
- A workload that went before its ConfigMap would roll on the old one, and nothing would roll it again.
- Without an inventory an addon that is switched off would leave its objects behind for good.
- The tenant's administrator can edit the inventory, and it must not make Lodia delete what Lodia never wrote.
  Inside a tenant no owner reference says whose an object is.

## Rejected

- **Informers in every tenant:** repair at once, for memory and connections that grow with the tenants.
- **A comparison with the render:** it needs the whole answer, which [the bounds](one-client-for-a-tenant.md) rule out, and misses a field that the render has dropped.
- **A hash in an annotation:** it says what was sent, and not whether somebody has changed the object since.
- **A record inside the tenant:** one more write through the same webhook, lost with a pass that is cut.
- **One list of all objects, not single looks:** pages from an untrusted server, and one object that cannot be read would stop every write.
- **An agent in every tenant that pulls its state:** one more component to keep at a version, where the platforms on top have node agents already.
- **The label `app.kubernetes.io/managed-by` as the sign of Lodia's own:** [the bindings that give Lodia its rights](no-system-masters.md) carry it, too, and are in no inventory.

## Consequences

- Repair is not instant: a CoreDNS that somebody deletes comes back within ten minutes.
  While a tenant waits for [a release](release-by-grant.md), Tenant only makes again what is missing: an edit by hand stays until the grant.
- A field that Lodia renders stays Lodia's.
  An autoscaler that changes the replicas of CoreDNS is set back by the next pass.
- Another owner's object under a name that Lodia renders keeps Lodia's out until it is deleted, and `AddonsApplied` names it.

## Code

- `internal/controller/tenant/inventory.go` — the inventory, the search for another owner's objects, and the prune.
- `internal/controller/tenant/written.go` — what is remembered of the applies, and the order of the next.
- `internal/controller/tenant/tenant_test.go` — `TestThePruneDeletesOnlyWhatLodiaApplied`, `TestAnotherOwnersObjectsAreNeitherAdoptedNorPruned` and `TestAnObjectTheTenantRefusesIsReportedAndNeverLeaks`.
