# A new release of Lodia changes a tenant only once it is granted, a few tenants at a time

Decided 2026-10-27.

## Decision

**The revision.**
The operator's version and a digest of the settings that it renders from make an operator revision.
Two revisions are equal or different, never older or newer.

**The hold.**
[The builder](one-controller-builds-a-control-plane.md), Tenant and the Datastore controller render a tenant with the running revision only once `status.target.operatorRevision` names it.
Until then they create what is missing and leave the rest as it is.
What cannot wait goes through: [repairs](upgrades-and-maintenance-windows.md), renewed certificates of etcd and of the tunnel, new keys for a class's bucket, and the public discovery documents.

**The grant.**
An edit of the tenant's `DatastoreClass` and an automatic patch wait in the same way.
The builder grants all three by these rules, in this order:

1. A new value of `lodia.io/maintain-requested-at` is a request, recorded whether or not anything waits.
2. Nothing, if the running release does not know a minor that the tenant is at.
3. At once and without a slot, everything: to a new tenant, on a request, and to a tenant that already has a slot.
   The revision alone: with an owner's edit or upgrade, and to a tenant that only it can make `Ready`.
4. Nothing while the owner has something to mend: a refusal, a failed upgrade, a version that Lodia does not run.
   [A refusal that only the grant can try](held-writes-by-dry-run.md) does not count.
5. At once and without a slot, the revision: for an endpoint that moved, and between the two rollouts of a change of ServiceAccount issuer.
   Here every refusal counts.
6. Nothing outside the window.
7. Nothing while the tenant is not `Ready` or a rollout is past its deadline.
8. Everything, in one slot.
   Who has waited longest comes first.

**The slots.**
At most `fleet.maxConcurrentRollouts` tenants have one, five by default.
A tenant gives it back once `Ready` has stayed true for a settling time after the rollout, 30 seconds by default.
A change that fails keeps its slot, and neither an edit nor a pause frees it.

## Why

- Without a grant, one changed default would restart every tenant in the middle of a working day.
  Gardener has the same two levers, [a window](https://github.com/gardener/gardener/blob/v1.154.0/docs/usage/shoot/shoot_maintenance.md#L11-L20) and [a limit](https://github.com/gardener/gardener/blob/v1.154.0/pkg/apis/config/gardenlet/v1alpha1/types.go#L315-L319).
- **A failed change keeps its slot**, so a release that breaks tenants stops after the fifth.
- **A slot has a settling time**, because a revision that changes no pod is done within seconds, before a probe can fail.
- **Rule 2 comes before every grant:** a controller that does not know a minor reports a cluster that works as down.
- **Rule 3 comes before 4 and 7:** a tenant that a release broke becomes `Ready` only with the next one.
- **Rule 5 comes after 4:** the grant's first write would be refused, and the rest of the release would roll outside the window.

## Rejected

- **Every tenant at once, when the operator starts:** the simplest code, and one bug reaches the whole fleet.
- **A hold of the pod templates alone:** a NetworkPolicy or kube-proxy's configuration reaches the fleet just as fast.
- **An operator for each tenant**, as [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.86/ARCHITECTURE.md) has: one more pod for each, and a second way to upgrade.
- **Revisions that are older or newer:** a rollback is an older version, and it has to reach the tenants as well.

## Consequences

- **A setting that a render reads has to go into the digest.**
  One that is left out changes every tenant at once.
- **An object that a release adds reaches every tenant at once, before any grant**, if the builder or the Datastore controller writes it, a NetworkPolicy too.
  It is missing, and they keep no list of what they wrote.
  One that Tenant adds waits, since the tenant's inventory does not name it yet.
- What somebody changed by hand stays until the grant.
- The slots are counted from `status`, so a restarted operator forgets none.

## Code

- `internal/operator/revision.go` — the digest, held by `TestTheRevisionChangesWithEachInputAndWithTheVersion`.
- `internal/controller/lifecycle/maintenance.go` — `grant` and `settle`.
  `TestTheGrantFollowsTheRulesInTheirOrder` names each case by its rule.
- `internal/fence` — how two tenants never take one slot.
- The tests named `TestAHeldPass…` in `internal/objectwrite` and `internal/controller` hold what a held pass may write.
