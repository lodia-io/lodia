---
paths:
  - "internal/controller/workloads/**"
  - "internal/etcddruid/**"
  - "internal/rehearsal/**"
---

# A control plane's pods

- Every container of a pod Lodia renders, the three Deployments, the copy and a rehearsal's Job, init containers and native sidecars included, takes the context of `podsecurity.Restricted`, through `restricted` in `render.go` for kube-apiserver's exception: no container sets a context of its own, and none writes outside a volume of its pod but the termination file the kubelet mounts ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
- etcd-druid's pods keep etcd-druid's contexts until the `Etcd` can set them (`todo.md`); Lodia mutates no other controller's pods.
- Every egress path of a control plane pod is a rule of its component's policy: a new destination that a platform opens itself goes into `docs/operate/namespaces.md` in the same change, and the policy's writer is the one that writes its ingress ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
