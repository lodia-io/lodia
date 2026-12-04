---
paths:
  - "internal/controller/workloads/**"
  - "internal/etcddruid/**"
---

# A control plane's pods

- Every container of a pod Workloads renders, the three Deployments and the copy, init containers and native sidecars included, takes the context of `restricted` in `render.go`: no container sets a context of its own, and none writes outside a volume of its pod ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
- etcd-druid's pods keep etcd-druid's contexts until the `Etcd` can set them (`todo.md`); Lodia mutates no other controller's pods.
