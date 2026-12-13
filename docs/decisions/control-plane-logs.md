# The platform's collector ships a tenant's logs, by names that Lodia promises

Decided 2026-12-07.

## Decision

- **Lodia ships no logs.**
  The collector that the management cluster already runs takes them, and Lodia promises what it selects them by ([Collect the logs](../guides/logs.md)).
- **The tenant's containers are `kube-apiserver`, `kube-controller-manager`, `kube-scheduler` and `audit`.**
  Their names, and the pod labels `lodia.io/control-plane` and `app.kubernetes.io/name`, change only as the API does.
- **No other name is promised.**
  The other containers run machinery of Lodia's own, or etcd, whose containers etcd-druid names.
- **No way to the logs leads through the tenant's API.**
  kube-apiserver runs without `profiling`, and `extraArgs` refuses `enable-logs-handler`.
- **The components log klog's text, and Lodia sets no verbosity.**
  A platform may change both in `extraArgs`.

## Why

- [GKE](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/about-logs), [EKS](https://docs.aws.amazon.com/eks/latest/userguide/control-plane-logs.html) and [AKS](https://learn.microsoft.com/en-us/azure/aks/monitor-aks-reference) give their customers the logs of these same components.
- A tenant can make its API server log a line of its choice, so only the pod's metadata says whose a line is.
- The copy that rehearses a minor step has a container `kube-apiserver` too, and only `app.kubernetes.io/name` tells it apart.
- `enable-logs-handler` serves the container's `/var/log` at `/logs` ([logs.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/routes/logs.go#L27-L60)), and the audit files lie there.
- `profiling` lets a tenant's administrator raise the verbosity with `PUT /debug/flags/v` ([config.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/config.go#L1122-L1146)).
  From level 8 on, the log holds what the API server sends to webhooks, Secrets included.
  The same switch lets them reset the metric that counts lost audit events.

## Rejected

- **A collector, or a field for exports, in each tenant:** memory and one more way out of the pods, for what one collector does.
- **Reading the logs through the tenant's API:** its API server would have to reach a service that reads the management cluster.
- **JSON by default:** klog's text is what upstream and kubeadm give, and `--vmodule` works only with it ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/component-base/logs/api/v1/options.go#L366-L383)).
- **A limit on `v`:** it would guard only a platform that passes a tenant's choice on unchecked, and take level 8 from the platform's own debugging.
- **konnectivity-server among the tenant's containers:** nobody has measured how much it logs (`todo.md`).
- **A recipe for each collector:** it goes stale with that collector's next release, while the same keys serve them all.

## Consequences

- Nobody can profile a tenant's kube-apiserver.
- The controller manager and the scheduler keep their profiling, because their NetworkPolicies admit nobody.
  Whoever opens one of those has to settle this first.

## Code

- `api/v1alpha1/names.go` and `api/v1alpha1/labels.go` — the names, promised in [Names and labels](../reference/names.md#containers) and held there by `test/api/contract_test.go`.
- `internal/controller/workloads/render.go` — `--profiling=false`.
- `api/v1alpha1/controlplane_types.go` — the flags that `extraArgs` refuses.
- `test/e2e/gate_test.go` — a tenant's administrator gets 404 for `/debug/flags/v` and `/debug/pprof/`.
