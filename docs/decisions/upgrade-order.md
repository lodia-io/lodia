# An upgrade goes one minor at a time, and each part follows what already runs

Decided 2026-10-25.

## Decision

[The builder](one-controller-builds-a-control-plane.md) writes one version, `status.target.version`: the one that the API server rolls to now.
Every other part takes its version from what runs, not from the target:

- the controller manager and the scheduler, from what every replica of the API server runs;
- the objects inside the tenant, from the oldest of the three.

A minor step has this order:

1. **The checks.**
   Every part is at the current target, etcd is healthy, no kubelet would fall more than three minors behind, and the controller manager is not [held](controller-manager-hold.md).
2. **The [rehearsal](rehearse-a-minor-step.md)** on a copy.
3. **A `Backup`**, unless the class has no store.
4. **The roll:** the API server, then the controller manager and the scheduler, then the objects inside the tenant.

If `spec.version` is several minors ahead, each minor on the way takes all four, and those between go to their newest patch.
A patch goes straight to the roll.
A step that fails stops the upgrade, which goes on by itself once the cause is gone.
A failed `Backup` stays failed, though: somebody has to delete it, and Lodia then takes another.

Until the target has moved, `spec.version` may go back to the target's minor, which gives the step up, and never below it.
The copy goes, and a `Backup` that was taken stays.
A step taken again is rehearsed again and takes a `Backup` of its own: the first may be days old.

## Why

- The [version skew policy](https://kubernetes.io/releases/version-skew-policy/) lets the controller manager and the scheduler trail the API server by one minor and kubelets by three, and lets nothing run ahead of it.
- Parts that follow what runs keep to that even if the decision has a bug.
  kubeadm [holds its addons back](https://github.com/kubernetes/kubernetes/blob/v1.37.1/cmd/kubeadm/app/cmd/phases/upgrade/addons.go#L62-L73) in the same way.
- Lodia takes no minor back, so the `Backup` from before the step is the only way back.
- The API server closes the race between an edit back and the move of the target.
  An edit of `spec` is checked with [the status that it stores](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiextensions-apiserver/pkg/registry/customresource/strategy.go#L159-L176), so none goes below a target that has moved.
  Lodia's write is [locked on the version](independent-controllers.md) of the object that it was decided on, so it fails where an edit came first.

## Rejected

- **A minor that never goes back:** a slip in `spec.version`, or a rehearsal that fails, would leave no way back though nothing has changed yet.
- **A target for each part:** a central plan for what each part can see for itself.
- **A wait for a leader between the steps:** a hold of the controller manager would stall an upgrade under way.

## Consequences

- Once the target has moved, the way back is a new `ControlPlane` at the old version, which [replaces the cluster](restore-replaces-the-source.md).
- `status.kubernetes.version` is the oldest version that any part runs, so it changes last.
  Cluster API reads it as the control plane's version, for which it wants [the minimum](https://github.com/kubernetes-sigs/cluster-api/blob/v1.14.3/docs/book/src/developer/providers/contracts/control-plane.md#L455-L457).
- The nodes are the owner's.
  An upgrade does not wait for the pods of the addons, which run there.
- Where Health cannot count all the nodes, no minor step starts: a list cut short says nothing of the oldest kubelet.

## Code

- The rule on `ControlPlane` in `api/v1alpha1/controlplane_types.go` — how far `spec.version` goes back.
- `internal/controller/lifecycle/decide.go` — `versionChange` and `minorStep`, the order.
- `imagesOf` in `internal/controller/workloads/workloads.go` and `newValues` in `internal/controller/tenant/render.go` — the parts that follow.
- `TestMinorUpgradeGate` in `test/e2e/upgrade_test.go` fails if a part is ever newer than the API server.
