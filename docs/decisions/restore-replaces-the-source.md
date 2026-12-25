# A restored `ControlPlane` replaces the `Backup`'s source, and its controllers wait for a release

Decided 2026-10-27.

## Decision

- **A restore replaces.**
  A new `ControlPlane` with `spec.restoreFrom` starts on another's data and takes its place: the same objects, UIDs, volumes and load balancers.
  A copy beside a living cluster is made with other tools ([Clone a cluster](../guides/clone.md)).
- **It serves at once, but runs no controller manager, and its components get no [credential](a-credential-per-component.md).**
  Both wait until the owner sets `release: Released` and no `ControlPlane` with the source's UID is left in the namespace; the controller manager also waits for the addons.
  A component that signs in through `spec.apiServer.authentication.jwt` is not held back, so [the guide](../guides/replace.md) stops it first.
- **Its identity is new:** PKI makes new CAs and keys, and adopts none that it finds under its names.
  So the old nodes join again.
- **The data is unbound before any API server reads it.**
  Lodia deletes the source's Nodes, the Leases of its nodes and components, certificate requests, bootstrap tokens and the copy of its client CAs, to which the API server [only adds](trust-ends-with-a-restart.md).
  At the end it leaves a key that says so.
  Each etcd transaction deletes at most 1,000 keys, and nothing once that key exists.
- **`DatastoreReady` waits for a full snapshot taken after that.**
  So a member that loses its disk later never brings the source's data back.
  Lodia asks the etcd only until `status.restore` is on record, and a record that is lost comes back from the key.

## Why

- The UIDs, volume handles and DNS owners that let a restore take over the source's world would destroy it beside a living one.
  A cloud controller manager, for one, names load balancers after the UIDs of Services ([cloud.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/cloud-provider/cloud.go#L89-L98)).
- Everybody stops the source first: [Gardener](https://github.com/gardener/gardener/blob/v1.154.0/docs/operations/control_plane_migration.md#L26) tears its control plane down, and [HyperShift](https://github.com/openshift/hypershift/blob/v0.1.86/docs/content/how-to/disaster-recovery/scenarios/same-cluster-restore.md#L70-L83) deletes the cluster's object.
- Lodia sees a source only on its own management cluster.
  For any other, the owner's release is the one word it has.
- Before the release the owner can look at the copy while the source still runs.

## Rejected

- **A clone that Lodia guards:** the list of what acts outside a cluster has no end.
- **Fencing across management clusters:** Gardener built it and removed it as "very difficult to manage in a multi-node ETCD setup" ([#6302](https://github.com/gardener/gardener/issues/6302)).
- **Holding the controller manager by its Lease,** as for [silent nodes](controller-manager-hold.md): that fails open by design, and races the first start.
- **The release as an annotation:** it falls away once its applier stops naming it, and the schema cannot check it.
  A field of `spec` that moves one way fails loudly.
- **One transaction for the whole clean-up:** the sidecar [replays no more than 10,240 operations](etcd-druid-assumptions.md#snapshots-and-restores) of one, so a cluster of about 5,000 nodes could not be restored.
- **The clean-up recorded in `status`:** a status is lost when the management cluster moves, and a key in etcd is not.

## Consequences

- The controller manager that waits counts as available in `APIServerReady`.
  Otherwise each would wait for the next: `AccessReady` for `APIServerReady`, the addons for `AccessReady`, the release for the addons, and `APIServerReady` for the release.
- The restored cluster keeps the UID of the source's `kube-system`, which some tools take for the cluster's ID.
- `extraArgs` refuses the flags that would move etcd's keys, since the clean-up names them.
- Not built: a permission of its own for a restore.
  Who may create a `ControlPlane` in a namespace reaches the data there anyway (`todo.md`).
- Not built: a restore that keeps the source's CAs or its issuer.

## Code

- `internal/controller/datastore/restore.go` — the checks and the snapshot.
- `internal/restore/cleanup.go` — the clean-up, which `make restore-keys` runs on the API server of every minor.
- `internal/restore/restore.go` — `Unreleased`, what a restored tenant waits for before it acts outside itself.
- `internal/controller/workloads/workloads.go` — `release`, which adds the addons to it, held by `TestTheReleaseWaitsForAddonsAppliedAtItsGenerationAndHoldsForGood`.
- `test/e2e/restore_test.go` — `TestRestoreGate`.
