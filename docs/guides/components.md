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
Lodia refuses the flags that it sets itself, and names each one.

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

The pods leave a lost node 10 seconds after Kubernetes has tainted it, about a minute after the loss.
If `tolerations` tolerates every taint, they stay there.
If they fit on one node alone, leaving it gains nothing, and Kubernetes' own five minutes are better:

```yaml
placement:
  tolerations:
    - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute, tolerationSeconds: 300}
    - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 300}
```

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
While they are on, it undoes your edits of them every minute, or with the release of Lodia that the cluster waits for.

`kubeProxy.mode` is `iptables` or `nftables`.
If your nodes are containers, as in kind, set `kubeProxy.conntrack.maxPerCore: 0`, or kube-proxy does not start.

### Names of your own network

CoreDNS can ask [other DNS servers for a zone](../reference/api.md#forwardzone), here for a company's names and for the names of the addresses in `10.0.0.0/8`:

```yaml
spec:
  addons:
    coreDNS:
      forwardZones:
      - zone: corp.example
        upstreams: [10.0.0.53, 10.0.1.53]
      - zone: 10.in-addr.arpa
        upstreams: ["10.0.0.53:5353", "[fd00::53]:5353"]
```

The cluster still answers for its own names, and for the addresses of its Services and the pods behind them, also where a zone holds them.
The queries leave from the nodes, so the DNS servers have to be reachable from there, and Lodia cannot see whether they are.
An edit takes effect within about two minutes, without a restart.

To check a zone, run `nslookup printer.corp.example.` in a pod, with a name of yours and the dot at its end, which keeps other domains from being tried:

- `SERVFAIL`: CoreDNS [has no answer from any of the servers](https://github.com/coredns/coredns/blob/v1.15.0/plugin/forward/forward.go#L293-L297), which mostly means that it does not reach them.
- `NXDOMAIN`: the server that answered does not know the name.
