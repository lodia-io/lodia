# While most of a tenant's nodes are silent, Lodia holds its controller manager's leader lease

Decided 2026-10-25.

## Decision

Every five seconds Health reads the leases of the tenant's nodes, from inside the management cluster and never through the endpoint that the nodes use.
A node is silent once its lease has not changed for 20 seconds by the operator's clock.

- **The hold.**
  When 60% of its nodes are silent and the API server answers, Health takes the leader lease of the controller manager.
  That one can no longer renew it, exits and waits, so nothing marks a node or evicts a pod.
- **The release.**
  Once fewer have been silent for two minutes, Health gives the lease back.
- **It never fights.**
  Health takes a lease that has expired or that a pod of this `ControlPlane` holds, and leaves any other alone.
- **It fails safe.**
  The lease ends by itself 60 seconds after Lodia stops renewing it.
- **A tenant with one node is never held**, since a link that broke looks like a machine that died.

`spec.health.holdControllerManager: false` turns it off for a tenant.

## Why

- When the link to a control plane breaks, every kubelet stops renewing its lease while its pods go on.
  The controller manager marks those nodes, and five minutes later their pods [are evicted](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/#taint-based-evictions).
- Kubernetes stops evicting when all nodes go silent at once, but a taint that was added before [stays](https://github.com/kubernetes/kubernetes/issues/131481).
  On 2026-10-20 such a cut cost a node of a Segla cluster every pod but its DaemonSets'.
- A lease rolls nothing, and needs nothing from upstream.
- Over one half of the nodes have to be silent, so that one dead machine of two is still evicted.
- **The timings are a race:** the controller manager has to exit before it marks the first node.
  With [upstream's 50 seconds](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/nodelifecycle/config/v1alpha1/defaults.go#L46) until a node is marked, 2.6 seconds would be left for a delay.
  With Lodia's 60 it is 12.6.

## Rejected

- **Scaling the controller manager to zero**, as Gardener's [dependency-watchdog](https://github.com/gardener/dependency-watchdog/blob/v1.8.0/internal/prober/scaler/scale.go#L22-L31) does: it would fight the builder over the replicas.
- **Longer tolerations:** the pods of a machine that really died would wait as long.
- **A longer grace period alone:** the eviction comes later, but it comes.
- **Upstream's 50 seconds with a sample every two:** a margin of 5.6 seconds, for two and a half times the reads.
- **No node lifecycle controller at all:** no pod would ever leave a dead node.

## Consequences

- During a hold no controller of the controller manager runs: no new ReplicaSets, no garbage collection, no certificates for nodes that join.
  The hold itself takes nothing from `Ready`.
- A node that really died is marked 10 seconds later than upstream would.
- The timings change only together.
  They are constants in `internal/contract`, the schema refuses the flags, and the operator does not start with settings that break the margin.
- The clock is in memory, and a list that fails starts it again, since the kubelets could not renew then either.
  So a hold can come too late when the operator fails over during a cut, or when a read hangs in the first half minute of one.
- Health has a hundred workers for its probes and a hundred for the nodes, the builder twenty, and the other controllers ten.
  A tenant that hangs holds one for half of the time, and many hang at once just when the others need their hold.
- Where Health cannot list the leases it keeps the hold that it has and takes none.
- A tenant with more nodes than `health.maxNodes`, 5,000 by default, is never held, and a hold that it has ends at once.
- A rotation that revokes the kubelets' certificates looks like a cut, so the hold is [turned off first](../guides/rotate-credentials.md#when-the-nodes-have-to-join-again).

## Code

- `internal/controller/health/nodes.go` — who is silent; `hold.go`, the lease.
  `hold_test.go` and `bounded_test.go` have a test for each case.
- `validate` in `internal/operator/config.go` — the margin, held by `TestTheHealthSettingsAreCheckedBeforeTheManagerStarts`.
- `test/e2e/hold_test.go` — every night both nodes of a tenant are cut off for ten minutes, and no pod may move.
