# Objects inside a tenant are compared on a timer, applied where they differ, and pruned by an inventory

Decided 2026-10-25.

## Decision

- **Tenant looks at its objects when something that they are rendered from changes, and every minute, and applies those that are not as rendered.**
  Lodia opens no watch in a tenant.
  A new certificate or CA alone brings no pass, since Tenant watches none of those Secrets: the next pass takes it up.
- **An object is as rendered while it has each value of the render, and Lodia's entry in `managedFields` names the same fields.**
  One more is a field that the render has dropped, and one fewer a field that [somebody else has changed](https://github.com/kubernetes-sigs/structured-merge-diff/blob/v6.4.2/merge/update.go#L131-L147).
  Other fields and elements are defaults or another's, but in a value that the API takes whole, such as a node selector.
- **What was refused or got no answer goes last in the next pass**, in the order in which it failed.
  [The bindings that give Lodia its rights](no-system-masters.md) always go first, since nothing works without them, and only a renewed certificate of the tunnel goes before them.
- **A workload whose pods read a ConfigMap only as they start names its hash, and waits behind it.**
  Those are kube-proxy, which [does not notice a new version of a mounted file](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-proxy/app/options.go#L294-L313), and [the konnectivity agents](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.35.0/cmd/agent/app/server.go#L146-L166).
  Where the ConfigMap is refused or another owner's, the workload stays as it is, or is made without the hash if it is missing.
  A held pass always makes a missing one so, since the ConfigMap may still be the granted revision's.
  The next apply brings the hash, and rolls the pods.
- **An inventory names what Lodia applied:** the ConfigMap `kube-system/lodia-inventory`.
  What it names and the render no longer holds is deleted.
- **Another owner's object is neither taken over nor deleted.**
  An object is Lodia's only if `managedFields` say that `lodia/tenant` applied it.
  That counts only before Lodia's first apply: what takes the place of an object in the inventory is written over.

## Why

- A cluster's webhooks are called for [each write](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go#L639-L642), also for one that changes nothing.
  One that hangs holds each write for its whole timeout, and a pass has a minute.
- A workload that went before its ConfigMap would roll on the old one, and nothing would roll it again.
- Without an inventory an addon that is switched off would leave its objects behind for good.
- The tenant's administrator can edit the inventory, and it must not make Lodia delete what Lodia never wrote.
  Inside a tenant no owner reference says whose an object is.

## Rejected

- **Informers in every tenant:** repair at once, for a thousand watches, caches and reconnect storms at a thousand tenants.
- **A memory of each apply,** as [for the management cluster](a-pass-starts-from-the-cache.md), whose cache holds no content.
  A new process would send everything once, and what a webhook made of an object would outlive the webhook.
- **client-go's `Extract` functions:** they decode the whole object, which [the bounds](one-client-for-a-tenant.md) rule out.
- **A hash in an annotation:** it says what was sent, and not what has changed since.
- **One list of all objects:** pages from an untrusted server, and one that cannot be read would stop every write.
- **An agent in every tenant that pulls its state:** one more component to keep at a version.
- **The label `app.kubernetes.io/managed-by` as the sign of Lodia's own:** the bindings carry it, too, and are in no inventory.

## Consequences

- Repair is not instant: a CoreDNS that somebody deletes comes back within a minute.
  While a tenant waits for [a release](release-by-grant.md), Tenant only makes again what is missing.
- An autoscaler that changes the replicas of CoreDNS is set back within a minute.
- What a webhook or a policy of the cluster changes in the render is sent again every minute.
  One that would refuse an object as it stands is met only with its next change.
- Another owner's object under a name that Lodia renders keeps Lodia's out until it is deleted, and `AddonsApplied` names it.

## Code

- `internal/controller/tenant/stands.go` — the comparison with the render.
- `internal/controller/tenant/written.go` — the apply, and what goes last.
- `internal/controller/tenant/inventory.go` — the inventory, the search for another owner's objects, and the prune.
- `internal/controller/tenant/tenant_test.go` — `TestThePruneDeletesOnlyWhatLodiaApplied`, `TestAnotherOwnersObjectsAreNeitherAdoptedNorPruned` and `TestAnObjectTheTenantRefusesIsReportedAndNeverLeaks`.
