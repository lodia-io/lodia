# While most of a tenant's nodes are silent, Lodia holds its controller manager's leader lease

Decided 2026-10-25.

## Decision

Every five seconds Health reads the leases of the tenant's nodes from inside the management cluster, never through their endpoint.
A node is silent once its lease has not changed for 20 seconds by the operator's clock.

- **The hold.**
  When 60% of its nodes are silent and the API server answers, Health takes the controller manager's leader lease.
  That one exits and waits, so nothing marks a node or evicts a pod.
- **The release.**
  Once fewer have been silent for two minutes, Health gives the lease back.
- **It never fights.**
  Health takes a lease only if it has expired or a pod of this `ControlPlane` holds it.
- **It fails safe.**
  The lease ends by itself 60 seconds after Lodia stops renewing it.
- **A node that is cordoned or being deleted counts only while it renews its lease**, which proves the link.
  A hold begins on a new list of the Nodes, or on the last where that fails.
- **A tenant with one node that counts is never held**, since a broken link looks like a dead machine.

`spec.health.holdControllerManager: false` turns it off for a tenant.

## Why

- When the link breaks, every kubelet stops renewing its lease while its pods go on.
  The controller manager marks those nodes, and five minutes later evicts [their pods](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/#taint-based-evictions).
- When most nodes go silent, Kubernetes may stop evicting, but an earlier taint [can stay](https://github.com/kubernetes/kubernetes/issues/131481).
  On 2026-10-20 that cost one node every pod but its DaemonSets'.
- What removes a machine by order marks its Node first:
  `kubectl drain`, [Cluster API's drain](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L939) and [cluster-autoscaler](https://github.com/kubernetes/autoscaler/blob/cluster-autoscaler-1.34.0/cluster-autoscaler/config/flags/flags.go#L177), by default since 1.34, cordon it, and Karpenter [deletes it](https://github.com/kubernetes-sigs/karpenter/blob/v1.15.3/pkg/controllers/nodeclaim/lifecycle/controller.go#L223-L226).
  Once the machine is gone, Cluster API [deletes the Node](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/core/reconcilers/machine/machine_controller.go#L654-L666) and Karpenter [drops its finalizer](https://github.com/kubernetes-sigs/karpenter/blob/v1.15.3/pkg/controllers/node/termination/controller.go#L279-L299).
  After `kubectl drain` and cluster-autoscaler it stays, since the cloud's controller [deletes no Node that is Ready](https://github.com/kubernetes/cloud-provider/blob/v0.38.0/controllers/nodelifecycle/node_lifecycle_controller.go#L161-L167): its silence, if counted, would keep a hold for good.
- A lease rolls nothing and needs nothing from upstream.
- The share is over one half, so that one dead machine of two is still evicted.
- **The timings are a race:** the controller manager has to exit before it marks the first node.
  [Upstream's 50 seconds](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/nodelifecycle/config/v1alpha1/defaults.go#L46) until a node is marked would leave 2.6 for a delay, and Lodia's 60 leave 12.6.

## Rejected

- **Scaling the controller manager to zero**, as Gardener's [dependency-watchdog](https://github.com/gardener/dependency-watchdog/blob/v1.8.0/internal/prober/scaler/scale.go#L22-L31) does: it would fight the builder over the replicas.
- **Longer tolerations:** the pods of a dead machine would wait as long.
- **A longer grace period alone:** the eviction still comes.
- **Upstream's 50 seconds with a sample every two:** a margin of 5.6 seconds, for 2.5 times the reads.
- **No node lifecycle controller:** no pod would leave a dead node.
- **cluster-autoscaler's [taint](https://github.com/kubernetes/autoscaler/blob/cluster-autoscaler-1.35.0/cluster-autoscaler/utils/taints/taints.go#L239-L257):** the cordon comes with it in every minor that Lodia runs.
- **The kubelet's own [report of a shutdown](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/nodeshutdown/nodeshutdown_manager_linux.go#L315-L318):** it takes `shutdownGracePeriod`, which kOps [turns off](https://github.com/kubernetes/kops/blob/v1.37.0/pkg/model/components/kubelet.go#L156-L164) with Amazon's CNI.

## Consequences

- A hold stops new ReplicaSets, garbage collection and the certificates of nodes that join.
  The hold itself takes nothing from `Ready`.
- The timings change only together.
  The controller manager's are constants in `internal/contract`, Health's are [settings](../reference/configuration.md#clusters) (`health.*`), and the operator refuses any that break the margin.
- The clock is in memory, and a failed list of the leases starts it again, keeps a hold and begins none.
  So a hold can come too late when the operator fails over during a cut, or a read hangs in its first half minute.
- Health has a hundred workers each for probes and for nodes.
  A tenant that hangs holds one half of the time, and many hang just when others need a hold.
- A tenant with more nodes than `health.maxNodes` is never held, and its hold ends at once.
- Machines that go without a mark look like a cut until somebody [deletes their Nodes](../runbooks/nodes-cut-off.md#if-the-machines-are-gone).
  So does a rotation that revokes the kubelets' certificates: the hold is [turned off first](../guides/rotate-kubelet-signer.md#when-the-nodes-have-to-join-again).
- A tenant of two with one cordoned is not held, and cordoning the silent nodes ends a hold.

## Code

- `internal/controller/health/nodes.go` — who is silent; `hold.go`, the lease.
- `validate` in `internal/operator/config.go` — the margin, held by `TestTheHealthSettingsAreCheckedBeforeTheManagerStarts`.
- `test/e2e/hold_test.go` — a nightly ten-minute cut of a tenant's two nodes: no pod may move.
