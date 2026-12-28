# Each start of an API server waits for its etcd

Decided 2026-12-27.

## Decision

- **kube-apiserver starts only once its etcd is ready, however long that takes.**
  `lodia-exec wait-etcd` stands in front of it in its own container, asks etcd's `/readyz` twice a second, and then becomes kube-apiserver.
- **It asks as kube-apiserver would:** at the address and with the CA and the client certificate that kube-apiserver's own flags name.
  It reads the files again at each try, and gives a try the 20 seconds that kube-apiserver gives a connection.
- **The liveness probe is `/livez` with one replica and with more,** so an API server that has been without etcd for 80 seconds ends, and its next start waits.
- **The startup probe gives a start an hour,** as it does the scheduler's.
- The init container `install` copies the program into the pod, as it does [for the scheduler](component-per-deployment.md).
  On kind it costs a new pod up to about a second, and a container that starts again nothing.
- Lodia still writes a tenant's first Deployments only once etcd serves, since [no API server may read a restored etcd](restore-replaces-the-source.md) that still holds what binds it to its source.

## Why

- Without etcd kube-apiserver ends [20 seconds after its start](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L67-L70).
  The kubelet starts it again ever later, [up to five minutes](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/kubelet.go#L174-L181) after its end, and nothing starts it sooner once etcd is back.
  After outages of 2 to 11 minutes on kind the API of one replica was back 2 to 292 seconds after etcd, and 2 to 9 with the wait.
- One that goes on without etcd asks again at growing intervals, too, [of up to two minutes](https://github.com/grpc/grpc-go/blob/v1.85.0/backoff/backoff.go#L47-L52), and separately for each kind of object.
- **Where etcd is only slow, the restart costs no API server that serves.**
  `/readyz` has [the same check of etcd](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/server/options/etcd.go#L478-L493) as `/livez`, and takes a replica out of its Service after some ten seconds.
  The new process is not killed again while etcd stays slow, since its startup probe asks `/livez`, too, for an hour.
- [A full etcd](free-a-full-etcd.md) is [ready, too](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/api/etcdhttp/health.go#L283-L296), so an API server still starts on it and serves reads.
- A wait in the container needs no operator and no request to the management cluster, and the pod keeps its place on the node.
- [vCluster](https://github.com/loft-sh/vcluster/blob/29335cbed22e/pkg/k8s/k8s.go#L112-L118) waits for etcd in front of kube-apiserver in the same way.

## Rejected

- **Deleting the pods that wait in vain,** as [Gardener](https://github.com/gardener/dependency-watchdog/blob/v1.9.0/internal/weeder/weeder.go#L67-L93) does for a while after etcd is back.
  Lodia would have to run at that moment, and tell the pods that wait in vain from those that end for another reason.
- **The wait in an init container:** it runs once for a pod, and not when the container starts again.
- **The copy by `konnectivity-gate`,** an init container of the same image: it would give [the gate](konnectivity.md), which lets every API server start, a second task and a way to fail.
- **Restart rules of the container:** its restarts [follow the back-off, too](https://github.com/kubernetes/enhancements/tree/master/keps/sig-node/5307-container-restart-policy).
- **A shorter back-off in the kubelet:** it is a setting of [each node](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#configurable-container-restart-delay), which is not Lodia's.
- **`/livez?exclude=etcd`,** as [HyperShift](https://github.com/openshift/hypershift/blob/83195fd9adc0/control-plane-operator/controllers/hostedcontrolplane/v2/assets/kube-apiserver/deployment.yaml#L36-L48) has it: an API server that goes on without etcd comes back later.
  With high availability every kind of object could be written 5 to 134 seconds after etcd was back, in eight outages on kind, instead of 2 to 4.
- **A bound on the wait:** without etcd kube-apiserver could only end.

## Consequences

- An API server that hangs at its start ends after an hour.
- A pod that waits is `Running` and not ready.
  Its log says how etcd answers, and `DatastoreReady` names the cause.
- An API server that ends for want of etcd takes [the 90 seconds of its grace](api-servers-end-before-etcd.md#why) before it waits.

## Code

- `cmd/lodia-exec` — `install` and `wait-etcd`.
- `waitingFirst` and `apiServer` in `internal/controller/workloads/render.go` — the wait and the probes, held by `TestTheRenderIsPinned`.
