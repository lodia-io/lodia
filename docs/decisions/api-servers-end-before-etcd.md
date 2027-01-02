# At a deletion the API servers end before their etcd

Decided 2026-12-21.

## Decision

[The builder](one-controller-builds-a-control-plane.md) takes these steps over a `ControlPlane` that is being deleted, and finds by looking which of them are done:

1. **What waits for nothing goes first, each step whatever became of the others.**
   The API server's Deployment is scaled to 0, and the Services of type `LoadBalancer` are deleted.
2. It waits until no API server runs, for two minutes at most.
3. etcd's StatefulSet goes, by its UID.
4. Each volume claim goes or stays, once no pod of this etcd is left.
   The class that the claim names is read live, since its last edit may be the one that keeps the claim.
5. Lodia's finalizer goes from the `ControlPlane`.

- **The two minutes hold back the StatefulSet alone.**
  Each process of Lodia counts them from its first pass that acts on the deletion: a pause before that pass does not use them up, and a later one does.
- **Nothing waits for an API server that cannot end:** while the StatefulSet counts no ready member, or once somebody else deletes it.
- **A refusal to scale or to delete a Service is told in `DatastoreReady`, and is no error of the pass.**
  Beside an error a pass sets no time to come back, and the back-off would stretch the two minutes.
- **What no owner reference takes goes once the `ControlPlane` is gone:** its [public documents](public-discovery.md), which are in another namespace.
  Where the cache holds them and no `ControlPlane`, one live read of that decides.

## Why

- **Without etcd kube-apiserver does not end.**
  Before it exits it gives up [the lease of its identity](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/component-helpers/apimachinery/lease/controller.go#L127-L137), and waits for a lock that the renewal holds while it calls etcd.
  So the kubelet killed each one after the 90 seconds of its grace.
  With etcd it ends in some 16 seconds, 15 of which are [Lodia's own pause](konnectivity.md).
- A cloud takes a while to remove a load balancer, and the garbage collector came to the Services only 6 to 32 seconds after the delete.
- Nothing is recorded before the wait, in which a garbage collector may take the StatefulSet.
  Each claim bears [whose it is](etcd-data-belongs-to-a-uid.md) and its class from the moment that it is made.
- Gardener keeps the same order: it [waits until the API server is gone](https://github.com/gardener/gardener/blob/5902d01b8d5d369faeb053489ce8bb113fbd7daf/pkg/gardenlet/controller/shoot/shoot/reconciler_delete.go#L538-L547), and [destroys etcd](https://github.com/gardener/gardener/blob/5902d01b8d5d369faeb053489ce8bb113fbd7daf/pkg/gardenlet/controller/shoot/shoot/reconciler_delete.go#L675-L679) after that.

## Rejected

- **Deleting the Deployment:** its status says when the last pod has ended ([`terminatingReplicas`](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/api/apps/v1/types.go#L554-L559)), so an event ends the wait.
  Deleted in the background it is gone before its pods, which somebody would have to list again and again.
  Deleted in the foreground it stays as long as a pod on a lost node, and blocks a new tenant of the name.
- **`--cascade=orphan`:** the garbage collector [takes the owner off all objects at once](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/garbagecollector/garbagecollector.go#L680-L702), so etcd could go under API servers that run on.
  [Nothing can take over](etcd-data-belongs-to-a-uid.md) what is left, so [a policy](no-admission-webhooks.md) refuses it.
- **A wait without a bound:** a pod on a lost node never goes, and a policy may refuse the scale for good.

## Consequences

- A deletion in the foreground, and that of the namespace, keep no order: everything goes at once, and the API servers take their 90 seconds.
- A new process counts the two minutes anew.
- Where the management cluster has `DeploymentReplicaSetTerminatingReplicas` turned off, the wait ends when the pods begin to end, and so does [that of an upgrade](upgrade-order.md).
- The controller manager and the scheduler go with the garbage collector.

## Code

- `internal/controller/workloads/deletion.go` — `End`, the scale and the Services of the first step.
- `internal/controller/datastore/deletion.go` — `Finalize`, the steps of etcd and its claims.
- `internal/controller/controlplane/controlplane.go` — `gone`, what is left once there is no `ControlPlane`.
- `internal/controller/controlplane/deletion_test.go` — the order, and what each pass sends.
  `TestPhase1Gate` holds on kind how the API servers end.
