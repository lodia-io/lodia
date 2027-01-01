# Each component of a control plane has a Deployment of its own

Decided 2026-10-25.

## Decision

The API server, the controller manager and the scheduler run in a Deployment each, and etcd in [a StatefulSet](lodia-runs-etcd-itself.md).
That is four pods for a single control plane and nine for a highly available one.

What serves the API server over a Unix socket, loopback or a shared file runs in its pod: konnectivity-server, lodia-signer, the end of the tunnel and the audit copier.

Three starts wait for another component:

- An API server waits until the agents on the nodes have found its konnectivity-server, for a minute at most.
- Each start of kube-apiserver waits [until etcd is ready](an-api-server-waits-for-etcd.md).
- Each start of kube-scheduler waits until the API server answers, however long that takes.

For the last two the init container `install` copies `lodia-exec` into the pod.
In the component's own container that program waits, and then becomes the component.

## Why

- A change should restart only the component that it concerns.
  A new flag of the controller manager restarts the controller manager, and the API goes on.
- A rollout starts the new pods before it ends the old ones, so the API stays up.
  Two replicas and a PodDisruptionBudget keep it up while a node is drained, too.
- A renewed serving certificate needs no rollout, since kube-apiserver reloads the file.
  konnectivity-server reloads its own [from v0.37.3 on](https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.3/cmd/server/app/options/options.go#L179).
  An earlier one, that of Kubernetes 1.36 or of a pin, does not, so a renewal rolls the pod (`todo.md`).
- A scheduler that starts before its API server asks again at growing intervals, of up to a minute ([reflector.go](https://github.com/kubernetes/client-go/blob/v0.38.0/tools/cache/reflector.go#L57-L68)).
  It works only once every one of its informers has got through.
  It also exits when it loses its Lease ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kube-scheduler/app/server.go#L334-L345)), so an API server that is away for more than ten seconds has it start again.
  After a minute away, kube-scheduler 1.37 was ready 42 to 47 s after the API server, and 0.2 s after it behind the wait.
- [Kubermatic](https://github.com/kubermatic/kubermatic/blob/92c58dec93e6168aaf2eac63401ec2c57d0fdb8a/pkg/resources/apiserver/is-running.go#L45-L50) puts a copied program in front of the process in the same way.
- [Gardener](https://github.com/gardener/gardener/blob/master/docs/development/high-availability-of-components.md) and [HyperShift](https://github.com/openshift/hypershift/blob/main/ARCHITECTURE.md) run their hosted control planes this way.

## Rejected

- **One pod for everything:** the fewest pods, but every change restarts the API.
- **konnectivity-server in a Deployment of its own:** the API server would need TLS to it and one more hop, where a socket does.
- **The scheduler's wait in an init container,** as [HyperShift](https://github.com/openshift/hypershift/blob/0a5e8e3d597e98413099a62238ec8e5948fe9fef/control-plane-operator/controllers/hostedcontrolplane/v2/kube_scheduler/component.go) has it: it runs once for a pod, and not when the container starts again.
- **A bound on that wait:** kube-scheduler can do nothing without its API server.
- **The container restart rule `RestartAllContainers`,** which would run an init container again: a kubelet may be [older than 1.36](https://kubernetes.io/releases/version-skew-policy/#kubelet), where it is [off](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/features/kube_features.go#L2088-L2091).
- **`lodia-exec` from an [image volume](https://kubernetes.io/docs/tasks/configure-pod-container/image-volumes/),** with no init container: the container runtime has to support it too, and Lodia does not ask for one that does.
- **The same wait for the controller manager:** it asks for its Lease every two to four and a half seconds, and starts its informers only once it leads.
  It led 0.2 to 3.8 s after an API server that came 42 s late, and 0.4 s after it behind the wait.
- **`delayCacheUntilActive` in the scheduler's configuration:** a replica that does not lead is then never ready ([server.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kube-scheduler/app/server.go#L230-L238)), and a rollout would not end.
- **Three API servers by default:** two already survive the loss of a node and a rollout.
  `spec.apiServer.replicas` raises it.

## Consequences

- A ConfigMap that a component reads only at its start is hashed into that component's pod template, so a change rolls it alone.
  A Secret does it by [a time](trust-ends-with-a-restart.md) in the same place.
  What a component reloads by itself has neither, or every renewal would be a rollout.
- A reload does not end requests that were authenticated before it.
  So the API server also rolls when a certificate leaves the client CA bundle, though it reloads that.
- The times are part of [what PKI answers](one-controller-builds-a-control-plane.md), so nothing else opens a Secret for them.

## Code

- `internal/controller/workloads/render.go` — the Deployments, their spread and their budgets, and what rolls each one.
  `TestEachConfigMapRollsTheComponentThatMountsItAndNoOther` and `TestOnlyASecretThatIsReadAtAStartRollsItsComponent` in the same package hold that.
- `cmd/lodia-exec` — `install` and `wait`, which hold the scheduler.
