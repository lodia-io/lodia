# A change that Lodia starts waits for the tenant's window, and an owner's change or a repair does not

Decided 2026-10-25.

## Decision

A change that Lodia starts waits for `spec.maintenance.timeWindow` and for a slot of the fleet ([release-by-grant](release-by-grant.md)).
Without a window it waits for the slot alone, and always until the tenant is `Ready` with every member of its etcd and nothing to mend.
Some cases wait for less ([rules 3 and 5](release-by-grant.md)): a tenant broken in its slot gets the next release at once.

| Change | When it rolls |
|---|---|
| an edit of `spec` | at once, and with it a release of Lodia that waits |
| a credential rotation that the owner started | at once |
| a new release of Lodia, or an operator setting that it renders from | in the window |
| an edit of the `DatastoreClass` | in the window: a class is shared, and an edit can restart the etcd of every tenant on it |
| new keys for the class's bucket, in a Secret that `secretRef` newly names | at once, and nothing restarts |
| a newer patch, with `autoUpdate.kubernetesVersion` | in the window |
| a ServiceAccount issuer that may leave [after its year](service-account-issuer.md) | with the next release, the next change of issuer, or a JWT authenticator that names it |
| a renewed certificate that [a component reads only at its start](trust-ends-with-a-restart.md) | at once; while a release waits, etcd's brings the images of that release's etcd-druid |
| an etcd member that came back from snapshots or empty | at once |
| a [loss of client trust](trust-ends-with-a-restart.md), such as the end of an old client CA | at once, the API server alone |
| an endpoint that moved | at once; a waiting release goes with it once [nothing is to mend](release-by-grant.md) |

A new value of `lodia.io/maintain-requested-at` grants everything that waits.
Lodia never removes the annotation, so a GitOps tool can keep it.

Lodia never writes `spec`: an automatic patch moves `status.target.version`.

## Why

- A window keeps a restart that nobody asked for out of the working day.
  What its owner starts, they start when it suits them.
- **An edit brings the waiting release with it**, since only the running release can render it.
- **A restored etcd member** comes back at revisions that the API server has already seen, since etcd-backup-restore [does not raise them](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/snapshot/restorer/restorer.go#L240-L248).
  Until it restarts, the API server lists objects that are gone and misses new writes.
  Here the wait is the defect.
- **A certificate that left the client CA bundle** still holds the requests that it opened, such as a watch or `exec`, until their API server stops.
  Before that a leaked credential is not cut off.
- **Neither takes a slot.**
  No release renders them, and a limit would make repairs wait for each other.
- **A moved endpoint** has already brought the disruption that a window puts off: until the roll, pods call the API at the old address.
- **A renewed certificate** waits for no release, since the time that restarts a component is the same for one that left.
- **`spec` has one writer, its owner.**
  A GitOps tool would take back what Lodia wrote there.

## Rejected

- **Minor upgrades that Lodia starts:** a minor can drop an API that a workload uses, so the owner asks for each in `spec.version`.
- **An endpoint's move that a waiting tenant renders without a grant:** two controllers would patch an address into the objects of another release.
- **A reason in `status.target`:** it repeated `Progressing`, which says why a change waits.

## Consequences

- A repair also reaches a tenant that waits for a release, if that release knows its version.
  A refused write of a file or of the Deployment does not stop it: only its annotation goes into the stored one, on which the pods restart.
- Both repairs wait for `CertificatesReady`, and for an `Etcd` that was deleted to serve again.
  They also wait while the tenant is paused, or while that Deployment or a file of it is another owner's, or a file is missing or its write unanswered.
- A renewal restarts etcd outside the window, and the API server where konnectivity is older than v0.37.3, [about every eight months](../guides/rotate-credentials.md).

## Code

- `internal/controller/lifecycle/maintenance.go` — `pendingChanges`, what waits; `window.go`, the window.
- `internal/controller/workloads/workloads.go` — `repairs`, what rolls although the rest waits.
- `internal/controller/datastore/datastore.go` — `holdClass`, the class that waits.
- `TestOperatorUpgradeInWindows` in `test/e2e/maintenance_test.go`.
