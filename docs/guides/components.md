---
description: "Set flags, feature gates, memory, CPU and placement for the API server, controller manager and scheduler of a hosted cluster."
---

# Tune the components

## Flags and feature gates

```yaml
spec:
  apiServer:
    extraArgs:
    - {name: max-requests-inflight, value: "800"}
    featureGates:
      MyGate: true
```

`controllerManager` and `scheduler` take the same two fields.
Lodia refuses the flags that it sets itself, but the message does not say which one it was.

A gate that the controller manager needs has to be set for `apiServer`, too.
If the gate belongs to an alpha or beta API, turn that API on as well, with the flag `runtime-config` of `apiServer`.
Without it a component can wait for ever, and no condition says so.

A change replaces the pods of that component only.
A flag that the component does not know keeps its new pod from starting, and the old one goes on working.
The message of `APIServerReady` names the pod, and [the log of its last run](../operate/troubleshooting.md#a-pod-does-not-start) names the flag.

## Memory and CPU

Every container has a memory limit that suits a cluster with about 1 GiB of objects, a hundred nodes and a few thousand pods:

| Container | CPU request | Memory request | Memory limit |
|---|---|---|---|
| `kube-apiserver` | 100m | 256Mi | 8Gi |
| `kube-controller-manager` | 50m | 64Mi | 4Gi |
| `kube-scheduler` | 20m | 32Mi | 512Mi |
| `etcd` | 50m | 128Mi | 8Gi |

For each MiB of objects the API server takes about 2.4 MiB of memory, and the controller manager 1.5.
etcd also keeps its last writes: an object of 1 MiB that changes 5,000 times costs each member 5 GiB.

A container that was killed at its limit shows `OOMKilled`.
Raise the limit, and name the request with it, or Kubernetes sets the request as high as the limit:

```yaml
spec:
  apiServer:
    resources:
      requests: {memory: 1Gi}
      limits: {memory: 16Gi}
```

etcd takes its memory from the `DatastoreClass`, in `etcd.resources` and `etcd.sidecarResources`.
The [chart's values](../reference/configuration.md#memory-and-cpu) hold the defaults for all clusters.

## Where the pods run

`spec.placement` takes `nodeSelector`, `tolerations` and `priorityClassName` for the API server, the controller manager and the scheduler.
etcd's are in the `DatastoreClass`.

## Pack pods onto fewer nodes

By default the scheduler spreads pods out.
To fill nodes one by one instead, for example where GPUs are scarce:

```yaml
spec:
  scheduler:
    nodeResourcesFit:
      scoringStrategy:
        type: MostAllocated
        resources:
        - {name: nvidia.com/gpu, weight: 100}
        - {name: cpu, weight: 1}
        - {name: memory, weight: 1}
```

This packs the pods of different workloads together.
The replicas of one workload still spread out.

## kube-proxy and CoreDNS

Lodia runs both in every cluster.
Turn one off if you bring your own, such as a network plugin that replaces kube-proxy:

```yaml
spec:
  addons:
    kubeProxy: {enabled: false}
```

`coreDNS` takes the same field, but your own DNS then has to answer at the tenth address of the first Service range.

Lodia then deletes what it installed.
While they are on, it undoes your edits of them every ten minutes, or with the release of Lodia that the cluster waits for.

`kubeProxy.mode` is `iptables`, `nftables` or `ipvs`.
If your nodes are containers, as in kind, set `kubeProxy.conntrack.maxPerCore: 0`, or kube-proxy does not start.
