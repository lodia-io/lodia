---
description: "Find out why a hosted control plane is not Ready, its API does not answer, logs and exec fail, or an edit does nothing."
---

# Troubleshooting

Ask the cluster first:

```sh
kubectl -n team-a describe controlplane prod-eu
```

The message of `Ready` names the part that fails, and [Conditions](../reference/conditions.md) explains every reason.
Lodia's log tells what happened before: conditions that changed, certificates that were renewed, and what failed on the way:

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
  `APIServerReady` quotes the first refusal, and only the events, as `FailedCreate`, have the newest one and those of etcd.
- **`Pending`**: it waits for room, for its disk or for another node.
  A highly available cluster needs three.
- **`CrashLoopBackOff`**: most often a flag or a feature gate is wrong.
  The log of the last run says which:

    ```sh
    kubectl -n team-a logs <pod> -c kube-apiserver --previous
    ```

- **`ContainerCreating`**, for a component of yours beside the cluster: its [credential](../guides/access.md#for-a-component) has no token yet.
  `kubectl -n team-a get componentcredentials` says why.
- **`OOMKilled`**: [raise the memory limit](../guides/components.md#memory-and-cpu), or it will come back.
- **An API server in `Init`** for up to a minute: that is normal.
  It waits for the agents on the nodes to connect.
- **A scheduler that is not ready** and logs `the API server does not answer yet`: look at the API server's pod first.
- **An etcd pod**: look into its containers `etcd` and `backup-restore`.
  If nothing there explains it, etcd-druid may have said more in `status.lastErrors`:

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

If only the public ones fail, check the DNS name, the Gateway or the load balancer, and `loadBalancerSourceRanges`.

A broken load balancer can go unnoticed here, because Lodia calls it from inside the management cluster.
So try the address from outside, too:

```sh
curl -k https://<the endpoint>/readyz
```

## `logs` and `exec` do not work

Then webhooks inside the cluster fail, too.
The API server reaches the nodes only through their [konnectivity agents](../concepts/networking.md#from-the-api-to-a-node):

```sh
kubectl --kubeconfig prod-eu.kubeconfig -n kube-system get pods -l k8s-app=konnectivity-agent
```

If the agents run and do not connect, the nodes cannot reach the second port or name of the endpoint.
[Join nodes](../guides/join-nodes.md#what-a-node-needs) lists what they need.

## Nodes go silent after the endpoint changed

`ControllerManagerHeld` says `NodesSilent`, and the nodes still read `Ready`, because Lodia [has stopped what would mark them](../concepts/silent-nodes.md).
A single node turns `NotReady`, and so does every node if the hold is turned off.

A kubelet goes on calling the address with which it joined.
On every node, put the one from `status.endpoint.apiServer` into `server` in `/etc/kubernetes/kubelet.conf`, and restart the kubelet.
[Keep an address](../install/addresses.md) next time.

## A node of the management cluster is lost

API servers, controller managers and schedulers start on another node after about a minute.
All pods of the lost one stay `Terminating`, and etcd's hold their disks.
Once you are sure that the machine is off, let them go:

```sh
kubectl taint node <node> node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
```

Take the taint away when the node is back.

## A certificate of etcd is gone

`DatastoreReady` says that Secrets which the `Etcd` mounts do not exist.
Restart no pod of that etcd: it could not start again.
Instead, let Lodia make the `Etcd` again with new certificates and on the same disks, which stops the API for a minute or two:

```sh
kubectl -n team-a wait controlplane/prod-eu --for=condition=CertificatesReady --timeout=5m &&
kubectl -n team-a delete etcd prod-eu-etcd
```

If the first command gives up, [a key is missing](../runbooks/ca-key.md): bring that back first.

## Lodia itself is down

Your clusters go on running and save their snapshots.
Edits, renewals, `Backup`s and requests for kubeconfigs wait until it is back.
Meanwhile, [sign a kubeconfig yourself](../runbooks/ca-key.md#when-the-operator-is-down); the tokens of components last for six days.
But nothing keeps the pods of [silent nodes](../concepts/silent-nodes.md) meanwhile, and behind a Gateway the pods of a cluster lose their API after about a month.

## An edit does nothing

The message of `Progressing` says what it waits for.
An edit of `spec` starts at once, but one of a `DatastoreClass`, apart from its credentials and region, or of the chart's values waits for each cluster's [maintenance window](../guides/upgrade-kubernetes.md#maintenance-windows).

## A look inside a pod

The images have no shell.
Use a debug container, which here runs as user 65532 and not as root:

```sh
kubectl -n team-a debug <pod> -it --image=busybox:1.37 --profile=restricted --target=kube-apiserver
```
