# Each start of an API server waits for its etcd

Decided 2026-12-27.

## Decision

- **kube-apiserver starts only once its etcd answers, however long that takes.**
  `lodia-exec wait-etcd` stands before it in its own container, sends etcd twice a second [the read of its own check](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L258-L270) through [the quorum](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/v3_server.go#L120-L126), and then becomes kube-apiserver.
- **It asks as kube-apiserver would:** with the addresses, CA and client certificate of its flags, read again at each try.
  A try has 20 seconds, as kube-apiserver gives a connection.
- **It waits for the bundles of CAs that its flags name, too,** as new as its pod was made for.
  A kubelet can mount [an older copy](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/util/manager/watch_based_manager.go#L315-L343).
  kube-apiserver reads etcd's [once](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L287-L296), and what it lets in by another [goes on](trust-ends-with-a-restart.md#why).
- **An API server ends when etcd is gone, and not when it is slow.**
  The liveness probe is `/livez`, and `--etcd-healthcheck-timeout=10s` gives etcd as long to answer as [a kubelet gives its Lease](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubelet/app/server.go#L776-L783).
  After some 80 seconds without one it ends, and its next start waits.
- **The readiness probe and Lodia's own ask `/readyz?exclude=etcd`.**
  That check would take its ten seconds there, and repeats its last error [for five](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L197-L217).
  `etcd-readiness` stays, which gives etcd two.
- **The startup probe gives a start an hour at least.**
- **The Deployments wait until the `ControlPlane`'s own `Etcd` has served once and no restore is ahead of it,** and then for nothing about etcd.
  So at a first start etcd's pod has its place before an API server that only waits can take it.
  And none reads [a restored etcd](restore-replaces-the-source.md) that still holds what binds it to its source.
  An `Etcd` that was deleted and made again has to serve once more.

## Why

- Without etcd kube-apiserver ends [20 seconds after its start](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L67-L70).
  The kubelet starts it again ever later, [up to five minutes](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/apis/config/v1beta1/defaults.go#L44-L45) after its end, even once etcd is back.
  On kind the API of one replica was back up to 292 seconds after etcd, and up to 9 with the wait.
- **A Service that leaves a replica out keeps its open connections,** and on those kubelets and watches live.
  By [the default of two seconds](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/config.go#L42) a slow etcd would end every API server that serves them, and no new one would pass its startup probe.
  [OpenShift](https://github.com/openshift/cluster-kube-apiserver-operator/blob/6ea3bb4c477c88376edb91cffee23e8229a1da8a/bindata/assets/config/defaultconfig.yaml#L109-L110) sets nine.
- [A full etcd](free-a-full-etcd.md) [answers that read](https://github.com/etcd-io/etcd/blob/v3.5.27/server/etcdserver/apply.go#L792-L809), too, so an API server starts on it and serves reads.
- [vCluster](https://github.com/loft-sh/vcluster/blob/29335cbed22e/pkg/k8s/k8s.go#L112-L118) waits so [for ten minutes at most](https://github.com/loft-sh/vcluster/blob/29335cbed22e/pkg/etcd/util.go#L18).

## Rejected

- **Deleting the pods that wait in vain,** as [Gardener](https://github.com/gardener/dependency-watchdog/blob/v1.9.0/internal/weeder/weeder.go#L67-L93) does for a while: Lodia would have to run at that moment.
- **The wait in an init container:** it runs once for a pod, and not when the container starts again.
- **A shorter back-off:** it is [each node's](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#configurable-container-restart-delay) setting.
- **`/livez?exclude=etcd`,** as [HyperShift](https://github.com/openshift/hypershift/blob/83195fd9adc0/control-plane-operator/controllers/hostedcontrolplane/v2/assets/kube-apiserver/deployment.yaml#L36-L48) has it: an API server that goes on without etcd asks again at intervals [of up to two minutes](https://github.com/grpc/grpc-go/blob/v1.85.0/backoff/backoff.go#L47-L52), for each kind of object.
  On kind it could write every kind up to 134 seconds after etcd was back, instead of 4.
- **A start beside etcd:** a new tenant on kind was ready ten seconds sooner, but hardly where kube-proxy writes its rules every ten seconds.
  Where room was short, such an API server kept the place that its etcd lacked.

## Consequences

- An edit during an outage adds as many pods that wait as there are replicas, and is `Failed` after ten minutes, until etcd is back.
  Where room is short, they can take the place of an etcd pod that has to move, unless `placement.priorityClassName` in the `DatastoreClass` [puts that first](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/#preemption).
- A wrong edit and any later change of the API server's pods in one outage, even a right edit or a moved endpoint, leave none until the spec is right.
  A Deployment [removes first the pods that are not ready](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/deployment/rolling.go#L128-L133), and then none is.
- An API server without etcd [takes all its grace](api-servers-end-before-etcd.md#why), so the liveness probe gives it 30 seconds, and a deletion 90.
  The next start waits for them.
- After an outage of less than 80 seconds kube-apiserver asks again at growing intervals, and may still end.

## Code

- `cmd/lodia-exec` — `install` and `wait-etcd`.
- `waitingFirst` and `apiServer` in `internal/controller/workloads/render.go` — the wait and the probes, held by `TestTheRenderIsPinned`.
- `Open` in `internal/controller/datastore/datastore.go` — when the Deployments may be written.
