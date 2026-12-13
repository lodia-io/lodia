# Each component of a control plane has a Deployment of its own

Decided 2026-10-25.

## Decision

The API server, the controller manager and the scheduler run in a Deployment each, and etcd in a StatefulSet of etcd-druid's.
That is four pods for a single control plane and nine for a highly available one.

What serves the API server over a Unix socket, loopback or a shared file runs in its pod: konnectivity-server, lodia-signer, lodia-tunnel and the audit copier.

No component waits for another in an init container.
The one gate there is holds an API server until the agents on the nodes have found its konnectivity-server, and for a minute at most.

## Why

- A change should restart only the component that it concerns.
  A new flag of the controller manager restarts the controller manager, and the API goes on.
- A rollout starts the new pods before it ends the old ones, so the API stays up.
  Two replicas and a PodDisruptionBudget keep it up while a node is drained, too.
- A renewed serving certificate needs no rollout, since kube-apiserver reloads the file.
  konnectivity-server does not reload its own, so that renewal still rolls the pod (`todo.md`).
- [Gardener](https://github.com/gardener/gardener/blob/master/docs/development/high-availability-of-components.md) and [HyperShift](https://github.com/openshift/hypershift/blob/main/ARCHITECTURE.md) run their hosted control planes this way.

## Rejected

- **One pod for everything:** the fewest pods, but every change restarts the API.
- **konnectivity-server in a Deployment of its own:** the API server would need TLS to it and one more hop, where a socket does.
- **Three API servers by default:** two already survive the loss of a node and a rollout.
  `spec.apiServer.replicas` raises it.

## Consequences

- A Secret or ConfigMap that a component reads only at its start is hashed into that component's pod template, so a change rolls it alone.
  What a component reloads by itself is not hashed, or every renewal would be a rollout.
- A reload does not end requests that were authenticated before it.
  So a certificate that leaves the client CA bundle rolls the API server by a stamp, not by a hash ([trust-ends-with-a-restart](trust-ends-with-a-restart.md)).
- A Secret's hash is the annotation that PKI writes on it, so Workloads hashes it without reading its data.

## Code

- `internal/controller/workloads/render.go` — the Deployments, their spread and their budgets, and what each one hashes.
- `TestEachConfigMapRollsTheComponentThatMountsItAndNoOther` and `TestOnlyARestartOnlyInputRollsItsComponent` in the same package hold it.
