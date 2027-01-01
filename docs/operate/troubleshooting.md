---
description: "Find out why a hosted control plane is not Ready, its API does not answer, logs and exec fail, or an edit does nothing."
---

# Troubleshooting

Ask the cluster first:

```sh
kubectl -n team-a describe controlplane prod-eu
```

`Ready` names the part that fails, and [Conditions](../reference/conditions.md) explains every reason.
Lodia's log tells what happened before:

```sh
kubectl -n lodia-system logs -l app.kubernetes.io/name=lodia --tail=-1 | grep prod-eu
```

With [`logLevel: debug`](../reference/configuration.md#the-operator-itself) it also has each failed check.

## A pod does not start

`APIServerReady` and `DatastoreReady` quote what a pod waits for, such as a node or its image.

```sh
kubectl -n team-a get pods -l lodia.io/control-plane=prod-eu
kubectl -n team-a get events --field-selector type=Warning
```

- **There is no pod**, or one too few: a quota or a policy of the namespace [refuses it](namespaces.md).
  `APIServerReady` quotes the first refusal, and the events, as `FailedCreate`, have the newest and etcd's.
- **`Pending`**: it waits for room, its disk or another node.
  A highly available cluster needs three.
- **`CrashLoopBackOff`**: most often by a wrong flag or feature gate, which the log of the last run names:

    ```sh
    kubectl -n team-a logs <pod> -c kube-apiserver --previous
    ```

- **`ContainerCreating`**, for a component of yours beside the cluster: its [credential](../guides/access.md#for-a-component) has no token yet.
  `kubectl -n team-a get componentcredentials` says why.
- **`OOMKilled`**: [raise the memory limit](../guides/components.md#memory-and-cpu).
- **An API server in `Init`**, normal for up to a minute: it waits for the agents on the nodes.
- **An API server or scheduler that logs `waiting`**: look first at what it waits `for`.
  If that is ready, the `error` beside it says why.
- **An etcd pod**: look into its containers `etcd` and `backup-restore`, and then at etcd-druid's `status.lastErrors`:

    ```sh
    kubectl -n team-a get etcds.druid.gardener.cloud prod-eu-etcd -o jsonpath='{.status.lastErrors}'
    ```

## The API does not answer

`Reachable` names each way that fails:

| In the message | What failed |
|---|---|
| `internal:` | the API server itself, so look at its pods |
| `api:` | its public address |
| `konnectivity:` | the address that the agents on the nodes call |
| `tunnel:` | the name that the proxies on the nodes call, with a Gateway |

If only the public ones fail, check DNS, the Gateway or load balancer, and `loadBalancerSourceRanges`.

Lodia calls them from the management cluster: try from outside.

```sh
curl -k https://<the endpoint>/readyz
```

If only one fails, an Envoy may hold 1,024 connections, and this number grows:

```sh
kubectl -n envoy-gateway-system port-forward <Envoy's pod> 19001 > port-forward.log &
curl -s --retry 5 --retry-connrefused localhost:19001/stats/prometheus | grep 'upstream_cx_overflow.*team-a/prod-eu-'
```

Stop [the flood](../install/endpoints.md#gateway) or [allow more](https://gateway.envoyproxy.io/docs/tasks/traffic/circuit-breaker/).
If neither helps within ten minutes, restart the Envoy, which cuts off every cluster once.

If the log of `tunnel` says `sessions at their cap`, raise [its memory limit](../reference/configuration.md#memory-and-cpu).

## `logs` and `exec` do not work

Then webhooks inside the cluster fail, too: the API server reaches the nodes only through their [konnectivity agents](../concepts/networking.md#from-the-api-to-a-node):

```sh
kubectl --kubeconfig prod-eu.kubeconfig -n kube-system get pods -l k8s-app=konnectivity-agent
```

If the agents run and do not connect, the nodes cannot reach the second port or name of the endpoint.
[Join nodes](../guides/join-nodes.md#what-a-node-needs) lists what they need.

## Nodes go silent after the endpoint changed

`ControllerManagerHeld` says `NodesSilent`, and the nodes still read `Ready`, because Lodia [has stopped what would mark them](../concepts/silent-nodes.md).
A single node turns `NotReady`, and so does every node if the hold is off.

A kubelet goes on calling the address with which it joined.
On every node, put the one from `status.endpoint.apiServer` into `server` in `/etc/kubernetes/kubelet.conf`, and restart the kubelet.
[Keep an address](../install/addresses.md) next time.

## A node of the management cluster is lost

API servers, controller managers and schedulers start elsewhere after a minute.
Pods of the lost one stay `Terminating`: etcd's hold their disks, the others any [rotation](../guides/rotate-credentials.md) that restarts them.
Once the machine is surely off, let them go:

```sh
kubectl taint node <node> node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
```

Take the taint away once it is back.

## etcd's members refuse each other

`DatastoreReady` stays at `2 of 3 members ready`, and a member's log says why, often a ready one's:

```sh
for n in 0 1 2; do kubectl -n team-a logs prod-eu-etcd-$n -c etcd | grep x509 | tail -n 1; done
```

- **`certificate signed by unknown authority`**: a [rotation](../guides/rotate-internal-cas.md) replaced a key that was lost with certificates of etcd.
- **`certificate has expired or is not yet valid`**: certificates ended before every member took the next ones.

If `CertificatesReady` says `CAMissing`, [mend that first](../runbooks/ca-key.md).
Then delete all three at once, which stops the API for a minute or two; their disks stay:

```sh
kubectl -n team-a delete pod prod-eu-etcd-0 prod-eu-etcd-1 prod-eu-etcd-2
```

## etcd's first member is made again and again

From Kubernetes 1.37 on, a change that began while it was away does not end.
Delete the second, which stops the API for a minute or two:

```sh
kubectl -n team-a delete pod prod-eu-etcd-1
```

## Lodia itself is down

Your clusters run on and save their snapshots.
Edits, renewals, `Backup`s and requests for kubeconfigs wait until it is back.
Meanwhile, [sign a kubeconfig yourself](../runbooks/ca-key.md#when-the-operator-is-down); the tokens of components last for six days.
But nothing keeps the pods of [silent nodes](../concepts/silent-nodes.md).

## An edit does nothing

`Progressing` says what it waits for.
An edit of `spec` starts at once, but one of a `DatastoreClass`, apart from its credentials and region, or of the chart's values waits for each cluster's [maintenance window](../guides/upgrade-kubernetes.md#maintenance-windows).

## A look inside a pod

The images have no shell, so use a debug container:

```sh
kubectl -n team-a debug <pod> -it --image=busybox:1.37 --profile=restricted --target=kube-apiserver
```
