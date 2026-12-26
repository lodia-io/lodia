---
description: "Limit the Events that a hosted cluster's API server takes, and hold its pods to a Pod Security level where a namespace has no label."
---

# Limit Events and set Pod Security defaults

Two admission plugins of the API server read a configuration, and `spec.apiServer.admission` holds both:

```yaml
spec:
  apiServer:
    admission:
      eventRateLimit:
        limits:
        - {type: Namespace, qps: 500, burst: 1000, cacheSize: 2000}
        - {type: User, qps: 500, burst: 1000}
      podSecurity:
        defaults: {enforce: baseline, enforceVersion: v1.38, warn: restricted}
        exemptions:
          namespaces: [kube-flannel]
```

The fields are Kubernetes' own, of [`EventRateLimit`](https://kubernetes.io/docs/reference/config-api/apiserver-eventratelimit.v1alpha1/) and [`PodSecurity`](https://kubernetes.io/docs/tasks/configure-pod-container/enforce-standards-admission-controller/).
Set one or both.
Without them nothing limits Events, and a namespace's labels alone decide about its pods.

A change replaces the API server's pods, at once and not in the maintenance window.

## Events

A client that repeats an Event without end fills etcd and slows every other request.
With `eventRateLimit` the API server answers `429` to the Events above a limit, and takes everything else as before.
A refused Event is lost: Kubernetes' own clients do not send it again.

- **Each API server counts by itself.**
  Three replicas let through up to three times the rate.
- **Only Events of the core API count.**
  Those that a client writes through `events.k8s.io` pass without a limit.

So the limits stop a program that went wrong, not somebody who means harm.

## Pod Security

`defaults` hold the pods of every namespace without a [label](https://kubernetes.io/docs/concepts/security/pod-security-admission/#pod-security-admission-labels-for-namespaces) of its own for that mode.
A label goes before them, and a cluster's administrator can set any.

**Begin with `warn`, then `enforce`.**
A pod is checked when it is created.
Those that run stay, but the one that replaces them, after a drain or an update, is refused if it is below the level.
With `warn`, whoever applies such a workload is told.
To find the pods that already run below a level, ask the cluster:

```sh
kubectl --kubeconfig prod-eu.kubeconfig label namespace --all --overwrite --dry-run=server \
  pod-security.kubernetes.io/enforce=baseline
```

It changes nothing, and warns of each such pod.
Run it before you set `enforce`: for a level that already holds, it says nothing.
Those of `kube-system` do not count.

**Name a version.**
`latest`, the default, is the API server's own minor, so an upgrade of Kubernetes can make a level stricter.

**Think of the network plugin.**
In a namespace of its own it needs the label `pod-security.kubernetes.io/enforce: privileged`, or a place among the exemptions.
Else a node that joins later has no network.

`kube-system` is always exempt, since kube-proxy and other parts of the cluster need the node's network.
A label there has no effect while `podSecurity` is set.

A user among the exemptions is exempt for pods that they create themselves.
The pods of their Deployments are made by a controller, and are checked.
