---
paths:
  - "internal/controller/workloads/**"
  - "internal/etcddruid/**"
---

# A control plane's pods

- Every container of a pod Workloads renders, the three Deployments and the copy, init containers and native sidecars included, takes the context of `restricted` in `render.go`: no container sets a context of its own, and none writes outside a volume of its pod but the termination file the kubelet mounts ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
- etcd-druid's pods keep etcd-druid's contexts until the `Etcd` can set them (`todo.md`); Lodia mutates no other controller's pods.
- Every egress path of a control plane pod is a rule of its component's policy and an arrow in `docs/README.md`: a new destination adds both in one change, and the policy's writer is the one that writes its ingress ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
