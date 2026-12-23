# Objects inside a tenant are applied again on a timer, and pruned by an inventory

Decided 2026-10-25.

## Decision

- **Tenant applies its objects when something that they are rendered from changes, and again every ten minutes.**
  Lodia opens no watch in a tenant.
  A new certificate or CA alone brings no pass, since Tenant watches none of those Secrets: the next pass takes it up.
- **An inventory names what Lodia applied:** the ConfigMap `kube-system/lodia-inventory`.
  What it names and the render no longer holds is deleted.
- **Another owner's object is neither taken over nor deleted.**
  `managedFields` tell it apart: an object is Lodia's only if `lodia/tenant` applied it.
  Tenant looks only before its first apply: what takes the place of an object in the inventory is written over.
- **Lodia applies only the fields that it renders.**
  Labels and annotations that a tenant's own tools add stay.

## Why

- With informers, a thousand tenants would mean a thousand watches, caches and reconnect storms, for objects that seldom change.
- Without an inventory an addon that is switched off would leave its objects behind for good.
- The tenant's administrator can edit the inventory, and it must not make Lodia delete what Lodia never wrote.
  Inside a tenant no owner reference says whose an object is.

## Rejected

- **Informers in every tenant:** repair at once, for memory and connections that grow with the tenants.
- **An agent in every tenant that pulls its state:** one more component to keep at a version, where the platforms on top have node agents already.
- **The label `app.kubernetes.io/managed-by` as the sign of Lodia's own:** [the bindings that give Lodia its rights](no-system-masters.md) carry it, too, and are in no inventory.

## Consequences

- Repair is not instant: a CoreDNS that somebody deletes comes back within ten minutes.
  While a tenant waits for [a release](release-by-grant.md), Tenant only makes again what is missing: an edit by hand stays until the grant.
- A field that Lodia renders stays Lodia's.
  An autoscaler that changes the replicas of CoreDNS is set back at the next apply.
- Another owner's object under a name that Lodia renders keeps Lodia's out until it is deleted, and `AddonsApplied` names it.

## Code

- `internal/controller/tenant/inventory.go` — the inventory, the search for another owner's objects, and the prune.
- `internal/controller/tenant/tenant_test.go` — `TestThePruneDeletesOnlyWhatLodiaApplied`, `TestAnotherOwnersObjectsAreNeitherAdoptedNorPruned` and `TestAnObjectTheTenantRefusesIsReportedAndNeverLeaks`.
