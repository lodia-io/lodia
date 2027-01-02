---
paths:
  - "internal/controller/workloads/**"
  - "internal/etcd/*.go"
  - "internal/rehearsal/**"
---

# A control plane's pods

- Every container of a pod Lodia renders, the three Deployments, etcd's StatefulSet, the copy and a rehearsal's Job, init containers and native sidecars included, takes the context of `podsecurity.Restricted`, through `restricted` in `render.go` for kube-apiserver's exception: no container sets a context of its own, and none writes outside a volume of its pod but the termination file the kubelet mounts ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
- etcd's pod alone names a group for its volume (`fsGroup`), since a driver may give that to root.
- Every egress path of a control plane pod is a rule of its component's policy: a new destination that a platform opens itself goes into `docs/operate/namespaces.md` in the same change ([decision](../../docs/decisions/control-plane-pods-locked-down.md)).
