# At a deletion the API servers end before their etcd

Decided 2026-12-21.

## Decision

[The builder](one-controller-builds-a-control-plane.md) takes these steps over a `ControlPlane` that is being deleted, and finds by looking which of them are done:

1. **What waits for nothing goes first, each step whatever became of the others.**
   The API server's Deployment is scaled to 0, and the Services of type `LoadBalancer` are deleted.
   The place of the snapshots goes on record, and each volume claim gets [its label](etcd-data-belongs-to-a-uid.md).
2. It waits until no API server runs, for two minutes at most.
3. The `Etcd` goes, once the place is on record and each claim has its label.
4. The snapshots go or stay, and then the claims.
   The class is read live for both, since its last edit may be the one that keeps them.
5. Lodia's finalizer goes from the copy of the class's credentials, and then from the `ControlPlane`.

- **The two minutes hold back the `Etcd` alone.**
  Each process of Lodia counts them from its first pass that acts on the deletion: a pause before that pass does not use them up, and a later one does.
- **Nothing waits for an API server that cannot end:** while no member of etcd is ready, or once somebody else deletes the `Etcd`.
- **A refusal to scale or to delete a Service is told in `DatastoreReady`, and is no error of the pass.**
  Beside an error a pass sets no time to come back, and the back-off would stretch the two minutes.
- **What no owner reference takes goes once the `ControlPlane` is gone:** its [public documents](public-discovery.md), which are in another namespace, and Lodia's finalizer on a copy that is left.
  Where the cache holds one of them and no `ControlPlane`, one live read of that decides for both.

## Why

- **Without etcd kube-apiserver does not end.**
  Before it exits it gives up its leases, and waits for a lock that their renewal holds while it calls etcd.
  From 1.36 on it is [the lease for its peers](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/reconcilers/peer_endpoint_lease.go#L162-L164), on 1.35 [that of its identity](https://github.com/kubernetes/kubernetes/blob/v1.35.0/staging/src/k8s.io/component-helpers/apimachinery/lease/controller.go#L129-L132).
  So the kubelet killed each one after the 90 seconds of its grace.
  With etcd it ends in some 16 seconds, 15 of which are [Lodia's own pause](konnectivity.md).
- A cloud takes a while to remove a load balancer, and the garbage collector came to the Services only 6 to 32 seconds after the delete.
- The place and the labels come before the wait, since in a foreground deletion the garbage collector deletes the `Etcd` meanwhile.
  Only while that is there can Lodia tell where the snapshots are, and that a claim without a label is this tenant's.
- Gardener keeps the same order: it [waits until the API server is gone](https://github.com/gardener/gardener/blob/5902d01b8d5d369faeb053489ce8bb113fbd7daf/pkg/gardenlet/controller/shoot/shoot/reconciler_delete.go#L538-L547), and [destroys etcd](https://github.com/gardener/gardener/blob/5902d01b8d5d369faeb053489ce8bb113fbd7daf/pkg/gardenlet/controller/shoot/shoot/reconciler_delete.go#L675-L679) after that.

## Rejected

- **Deleting the Deployment:** its status says when the last pod has ended ([`terminatingReplicas`](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/api/apps/v1/types.go#L554-L559)), so an event ends the wait.
  Deleted in the background it is gone before its pods, which somebody would have to list again and again.
  Deleted in the foreground it stays as long as a pod on a lost node, and blocks a new tenant of the name.
- **`--cascade=orphan`:** the garbage collector [takes the owner off all objects at once](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/garbagecollector/garbagecollector.go#L680-L702), so the `Etcd` could go under API servers that run on.
  [Nothing can take over](etcd-data-belongs-to-a-uid.md) what is left, so [a policy](no-admission-webhooks.md) refuses it.
- **A wait without a bound:** a pod on a lost node never goes, and a policy may refuse the scale for good.

## Consequences

- A deletion in the foreground, and that of the namespace, keep no order: everything goes at once, and the API servers take their 90 seconds.
- A new process counts the two minutes anew.
- Where the management cluster has `DeploymentReplicaSetTerminatingReplicas` turned off, the wait ends when the pods begin to end, and so does [that of an upgrade](upgrade-order.md).
- The controller manager and the scheduler go with the garbage collector.

## Code

- `internal/controller/workloads/deletion.go` — `End`, the scale and the Services of the first step.
- `internal/controller/datastore/deletion.go` — `Finalize`, its record and its labels, and the steps after it.
- `internal/controller/controlplane/controlplane.go` — `gone`, what is left once there is no `ControlPlane`.
- `internal/controller/controlplane/deletion_test.go` — the order, and what each pass sends.
  `TestPhase1Gate` and `TestHighAvailabilityGate` hold on kind how the API servers end.
