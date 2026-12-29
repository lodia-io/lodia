# A new release of Lodia changes a tenant only once it is granted, a few tenants at a time

Decided 2026-10-27.

## Decision

**The revision.**
The operator's version and a digest of its render settings make an operator revision.
It has no order, since a rollback must reach the tenants.

**The hold.**
[The builder](one-controller-builds-a-control-plane.md) and Tenant render a tenant with the running revision only once `status.target.operatorRevision` names it.
Until then they create what is missing and leave the rest.
What cannot wait goes through: [repairs](upgrades-and-maintenance-windows.md), etcd's and the tunnel's certificates, new keys for a class's bucket, a single etcd's NetworkPolicies while snapshots fail, and public discovery documents.

**The grant.**
An edit of the `DatastoreClass` and an automatic patch wait, too.
The builder grants all three by these rules, in order:

1. A new value of `lodia.io/maintain-requested-at` is a request, recorded even if nothing waits.
2. Nothing, if the running release does not know a minor that the tenant is at.
3. At once, without a slot, everything: to a new tenant, on a request, and to one in a slot.
   The revision alone: with an owner's edit or upgrade, and to a tenant whose addons or restore only it can finish.
   Where rule 7 waits for a bucket, an upgrade counts once the version has moved.
4. Nothing while the owner has something to mend: a refusal, a failed upgrade, a rollout past its deadline, an unsupported version.
   [A refusal that only the grant can try](held-writes-by-dry-run.md) does not count.
5. At once, without a slot, the revision: for an endpoint that moved, and between the two rollouts of a new ServiceAccount issuer.
   Here every refusal counts.
6. Nothing outside the window.
7. Nothing while the tenant is not `Ready`, or its etcd of three lacks a member or rolls.
   No revision, nor a patch beside it, while a single etcd's bucket fails (`BackupFailed`), unless the class was edited.
8. Everything, in one slot, who has waited longest first.

**The slots.**
At most `fleet.maxConcurrentRollouts` tenants have one, five by default, counted from `status`.
A tenant gives it back once `Ready` has stayed true for a settling time after the rollout, 30 seconds by default.
A failed change keeps its slot through an edit or pause.
So a release that breaks tenants stops after the fifth.

## Why

- Without a grant, one changed default would restart every tenant at once.
  Gardener has [a window](https://github.com/gardener/gardener/blob/v1.154.0/docs/usage/shoot/shoot_maintenance.md#L11-L20) and [a limit](https://github.com/gardener/gardener/blob/v1.154.0/pkg/apis/config/gardenlet/v1alpha1/types.go#L315-L319).
- **A slot settles**, since a revision that changes no pod is done before a probe can fail.
- **Rule 2 comes before every grant:** a controller that does not know a minor reports a working cluster as down.
- **Rule 3 comes before 4 and 7:** a tenant that a release broke in its slot becomes `Ready` only with the next one.
- **Rule 5 comes after 4, so a moved endpoint waits:** the grant would mostly be refused or stand still, the rest rolling outside the window.
- **Rule 7 counts etcd's members:** with one away the tenant is `Ready`, and a roll [can take a second](etcd-druid-assumptions.md#pods-jobs-and-secrets) and the quorum.
  [Cluster API](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/preflight.go#L153-L207) waits for every member.
- **A single member starts only [while its bucket answers](etcd-druid-assumptions.md#snapshots-and-restores)**, which an edit of the class or new NetworkPolicies may mend.

## Rejected

- **A hold of the pod templates alone:** a NetworkPolicy or kube-proxy's configuration reaches the fleet as fast.
- **An operator for each tenant**, as [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.86/ARCHITECTURE.md) has: one more pod each, and a second upgrade path.

## Consequences

- **A setting that a render reads goes into the digest:** one left out changes every tenant at once.
- **An object that a release adds reaches every tenant at once** if the builder writes it, and waits if Tenant does.
- **Certificates, `cluster-info`'s CA and [Lodia's bindings](no-system-masters.md) know no grant:** a changed one reaches every tenant at once, and [may restart it](trust-ends-with-a-restart.md).
- **Rule 7 does not cover** what rules 3 and 5 grant, a new certificate of etcd, or a member lost during the roll.
  A failing bucket shows once snapshots are late.

## Code

- `internal/operator/revision.go` — the digest, held by `TestTheRevisionChangesWithEachInputAndWithTheVersion`.
- `internal/controller/lifecycle/maintenance.go` — `grant` and `settle`, held rule by rule by `TestTheGrantFollowsTheRulesInTheirOrder`.
- `internal/fence` — how two tenants never take one slot.
- `TestAHeldPass…` in `internal/objectwrite` and `internal/controller` — what a held pass may write.
