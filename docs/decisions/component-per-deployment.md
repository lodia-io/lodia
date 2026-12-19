# Each component of a control plane has a Deployment of its own

Decided 2026-10-25.

## Decision

The API server, the controller manager and the scheduler run in a Deployment each, and etcd in a StatefulSet of etcd-druid's.
That is four pods for a single control plane and nine for a highly available one.

What serves the API server over a Unix socket, loopback or a shared file runs in its pod: konnectivity-server, lodia-signer, lodia-tunnel and the audit copier.

Two init containers hold a start.
One holds an API server until the agents on the nodes have found its konnectivity-server, and for a minute at most.
The other holds the scheduler until its API server answers.

## Why

- A change should restart only the component that it concerns.
  A new flag of the controller manager restarts the controller manager, and the API goes on.
- A rollout starts the new pods before it ends the old ones, so the API stays up.
  Two replicas and a PodDisruptionBudget keep it up while a node is drained, too.
- A renewed serving certificate needs no rollout, since kube-apiserver reloads the file.
  konnectivity-server does not reload its own, so that renewal still rolls the pod (`todo.md`).
- A scheduler that starts before its API server asks again at growing intervals, of up to a minute ([reflector.go](https://github.com/kubernetes/client-go/blob/v0.38.0/tools/cache/reflector.go#L57-L68)).
  It is ready only once every one of its informers has got through, so the new cluster waits for it.
  HyperShift holds its scheduler [the same way](https://github.com/openshift/hypershift/blob/0a5e8e3d597e98413099a62238ec8e5948fe9fef/control-plane-operator/controllers/hostedcontrolplane/v2/kube_scheduler/component.go).
- [Gardener](https://github.com/gardener/gardener/blob/master/docs/development/high-availability-of-components.md) and [HyperShift](https://github.com/openshift/hypershift/blob/main/ARCHITECTURE.md) run their hosted control planes this way.

## Rejected

- **One pod for everything:** the fewest pods, but every change restarts the API.
- **konnectivity-server in a Deployment of its own:** the API server would need TLS to it and one more hop, where a socket does.
- **The scheduler's Deployment only once the API server is ready:** that helps a new cluster, and not one that loses both pods with their node.
- **`delayCacheUntilActive` in the scheduler's configuration:** a replica that does not lead is then never ready ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kube-scheduler/app/server.go#L230-L238)), and a rollout would not end.
- **The same wait for the controller manager:** it asks for its Lease [every two seconds](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/component-base/config/v1alpha1/defaults.go#L43-L45), and starts its informers [only once it leads](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kube-controller-manager/app/controllermanager.go#L425-L438).
- **Three API servers by default:** two already survive the loss of a node and a rollout.
  `spec.apiServer.replicas` raises it.

## Consequences

- A Secret or ConfigMap that a component reads only at its start is hashed into that component's pod template, so a change rolls it alone.
  What a component reloads by itself is not hashed, or every renewal would be a rollout.
- A reload does not end requests that were authenticated before it.
  So a certificate that leaves the client CA bundle rolls the API server by a stamp, not by a hash ([trust-ends-with-a-restart](trust-ends-with-a-restart.md)).
- A scheduler whose container alone restarts does not wait again, since init containers run again only [with the whole pod](https://kubernetes.io/docs/concepts/workloads/pods/init-containers/#pod-restart-reasons).
- A Secret's hash is the annotation that PKI writes on it, so Workloads hashes it without reading its data.

## Code

- `internal/controller/workloads/render.go` — the Deployments, their spread and their budgets, and what each one hashes.
- `cmd/lodia-tunnel` — `wait`, which holds the scheduler.
- `TestEachConfigMapRollsTheComponentThatMountsItAndNoOther` and `TestOnlyARestartOnlyInputRollsItsComponent` in the same package hold it.
