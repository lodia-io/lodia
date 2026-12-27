# A control plane leaves a lost node after 10 seconds

Decided 2026-12-27.

## Decision

- **The API server, the controller manager and the scheduler tolerate `node.kubernetes.io/not-ready` and `node.kubernetes.io/unreachable` for 10 seconds**, with one replica and with more.
- **A toleration in `spec.placement.tolerations` stands instead** for each of the two taints that it tolerates, also with the effect `NoSchedule` alone.
- **etcd's pods get neither:** their tolerations are the `DatastoreClass`'s alone.
- **No field and no flag holds the number.**

## Why

- By default a pod stays for [300 seconds](https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/defaulttolerationseconds/admission.go#L44-L45) on a node that is lost.
  Meanwhile a control plane with one API server has no API.
  On kind that took 349 seconds, 44 of them until Kubernetes saw the loss, and 65 with 10 seconds.
- These pods hold no data, so where they fit on another node, one that comes back after a minute has only cost a start elsewhere, as a drain does.
- A network that fails does not move everything at once: Kubernetes empties [one node of a zone in 10 seconds](https://kubernetes.io/docs/concepts/architecture/nodes/#rate-limits-on-eviction) at most.
  It slows down or stops while 55% of a zone's nodes are unhealthy, but not [for one or two](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/nodelifecycle/node_lifecycle_controller.go#L1342-L1361).
  Of several zones, one that is lost whole is emptied all the same.
- A pod that tolerates `NoSchedule` [may be put back](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/scheduler/framework/plugins/tainttoleration/taint_toleration.go#L102-L115) on the lost node, where it never starts.
  With 10 seconds each component would leave six such pods a minute there.
- [HyperShift](https://github.com/openshift/hypershift/blob/83195fd9adc0/support/controlplane-component/defaults.go#L50-L57) gives its API servers 10 seconds too, unless the user tolerates the taint.

## Rejected

- **The same for etcd:** a StatefulSet [replaces no pod of a lost node](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/) until the node is back, its Node object is gone or a person acts.
- **Affinity that keeps a tenant's pods on one node:** it would save the minute that the loss of the API server's node costs.
  But every drain of etcd's node would then stop the API some 7 seconds longer, since the API server would start while etcd is away and have to start again.

## Consequences

- A placement that tolerates every taint, as `operator: Exists` alone does, keeps the pods on a lost node until it is back, its Node object is gone or a person acts.
- **Where the pods fit on no other node, a kubelet that is silent for a minute costs their restart.**
  On kind the API was away for 43 seconds instead of 28, and for 45 instead of none where the kubelet said `NotReady` and the containers went on.
  [A placement](../guides/components.md#where-the-pods-run) brings the 300 seconds back.
- Where etcd is on the lost node, too, the new API server cannot start until etcd is back.
  Then it waits for the kubelet to start it again, for [up to five minutes](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#restart-policy) after a long loss.
  On kind a node that was gone for six minutes took the API away for 533 seconds, and for 391 with the 300 seconds.
- An API server that holds the last copy of a lost key would leave, too, so [the runbook](../runbooks/ca-key.md) first has it stay.
- The copy that [rehearses a minor step](rehearse-a-minor-step.md) leaves as soon, and Lodia starts another.

## Code

- `leavingALostNode` in `internal/controller/workloads/render.go`, held by `TestEveryComponentLeavesALostNodeAfterTenSecondsUnlessThePlacementToleratesItsTaint`.
