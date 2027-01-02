---
description: "Runbook: etcd of a hosted cluster has no leader or does not answer. See what keeps it down, bring it back, and go on when its disk is lost."
---

# etcd lost its quorum

Alert: [`LodiaEtcdNoLeader`](../operate/alerts.md#lodiaetcdnoleader).
`DatastoreReady` says `QuorumLost`.

Too few members of the cluster's etcd work to agree on a write: where it has only one, that one is down.
The cluster's API is down, and its pods keep running.

A single etcd that restarts shows the same for a short while, and comes back by itself.

## 1. See what keeps it down

```sh
kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.conditions[?(@.type=="DatastoreReady")].message}{"\n"}'
kubectl -n team-a get pods -o wide -l lodia.io/control-plane=prod-eu,app.kubernetes.io/name=etcd
```

The message names the pod and what it waits for.
For more, see how etcd last ended, and read its log, with `--previous` the one before its last restart:

```sh
kubectl -n team-a get pod prod-eu-etcd-0 \
  -o jsonpath='{.status.containerStatuses[?(@.name=="etcd")].lastState.terminated}{"\n"}'
kubectl -n team-a logs prod-eu-etcd-0 -c etcd --tail=50
```

## 2. Bring them back

- **The node is down:** bring it back, and etcd comes back with it.
  If the node is gone for good, [let its pods go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost), and etcd starts on another one if its disk can follow.
- **`Pending`, `ContainerCreating`, `ImagePullBackOff` or no pod at all:** the message says what the pod waits for.
- **`OOMKilled`, the code 137 or the signal 9:** raise the memory limit in `etcd.resources` of the `DatastoreClass`, with its request.
  Every other cluster on the class restarts its etcd for this, too, each in its window.
  Then let this cluster take it at once:

    ```sh
    kubectl -n team-a annotate controlplane prod-eu --overwrite \
      lodia.io/maintain-requested-at="$(date -u +%FT%TZ)"
    ```

    Within a few minutes Lodia replaces the pod by itself.

- **etcd ends with another code, over and over:** its log with `--previous` says why.
  If the disk is full or broken, mend it.
  If the database is damaged, go on below as if the disk were lost.
- **The pod is ready, and the message says `does not answer`:** etcd works, and Lodia cannot reach it.
  A network policy of yours may stand between them: Lodia's pods call etcd's on the ports 2379 and 2381.
- **`reads nothing through its quorum`:** if it stays so for a few minutes, delete the pod:

    ```sh
    kubectl -n team-a delete pod prod-eu-etcd-0
    ```

- **`starts no etcd on` its volume:** the message ends with the reason.
  With `Foreign` it is another cluster's: keep it, and go on below.
  Otherwise mend the disk, or go on as if it were lost.
- **`marked for deletion`:** somebody has deleted the claim, and the disk goes as soon as the pod ends.
  Leave the pod and its node alone, and keep the disk at once with the second step of the next section.
  Then copy it, and go on below.
- **`holds no data`**, or a disk that is gone for good: go on below.

## 3. If its disk is lost

Lodia never begins an empty etcd in the place of one that had data: it waits for you.

With a copy of the disk, such as a snapshot of your storage, the cluster goes on as it was at that time.
Without one it begins empty, and **everything in it is lost**.

1. Pause the cluster, and save its claim:

    ```sh
    kubectl -n team-a patch controlplane prod-eu --type merge -p '{"spec":{"paused":true}}'
    kubectl -n team-a get pvc data-prod-eu-etcd-0 -o yaml > old-claim.yaml
    ```

2. If anything may still be on the old disk, keep it:

    ```sh
    pv=$(kubectl -n team-a get pvc data-prod-eu-etcd-0 -o jsonpath='{.spec.volumeName}')
    kubectl patch pv "$pv" --type merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
    ```

    Go on only if it says `patched`.

3. Delete etcd and its claim.
   This lasts until the pod has ended, and if it hangs, the pod sits on a lost node: [let it go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost).

    ```sh
    kubectl -n team-a delete statefulset prod-eu-etcd
    kubectl -n team-a delete pvc data-prod-eu-etcd-0
    ```

4. With a copy, make the claim again from it, here from a `VolumeSnapshot`.
   Lodia knows the disk by these labels and the annotation.
   To begin empty, leave this step out.

    ```yaml
    apiVersion: v1
    kind: PersistentVolumeClaim
    metadata:
      name: data-prod-eu-etcd-0
      namespace: team-a
      labels:
        app.kubernetes.io/name: etcd
        lodia.io/control-plane: prod-eu
        lodia.io/control-plane-uid: <as in old-claim.yaml>
      annotations:
        lodia.io/datastore-class: <as in old-claim.yaml>
    spec:
      accessModes: [ReadWriteOnce]
      storageClassName: <as in old-claim.yaml>
      resources:
        requests: {storage: <as in old-claim.yaml>}
      dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: <your snapshot>}
    ```

5. End the pause, and wait for etcd:

    ```sh
    kubectl -n team-a patch controlplane prod-eu --type merge -p '{"spec":{"paused":false}}'
    kubectl -n team-a wait controlplane/prod-eu --for=condition=DatastoreReady --timeout=10m
    ```

## 4. Restart the rest

This is for after section 3 alone.
The API server does not know that etcd went back in time, so it goes on showing objects that are gone.
Restart it, and then the controller manager and the scheduler:

```sh
kubectl -n team-a rollout restart deployment/prod-eu-kube-apiserver
kubectl -n team-a rollout status deployment/prod-eu-kube-apiserver
kubectl -n team-a wait deployment/prod-eu-kube-apiserver --for=jsonpath='{.status.terminatingReplicas}'=0 --timeout=2m
kubectl -n team-a rollout restart deployment/prod-eu-kube-controller-manager deployment/prod-eu-kube-scheduler
```

The `wait` lets the old API servers end, since for a while they still answer with objects that are gone.
If it runs out, one of them sits on a lost node: go on with the last command.

Then restart the kubelet on every node: until then it goes on with what it knew, and a node that etcd has lost does not come back.
Lodia puts its own parts into an empty cluster again, and everything else is yours to install.

Tell the cluster's owner what was lost.
A disk or a load balancer that the cluster made since the copy may be left over.
Once all is well, delete the old disk that you kept: its `PersistentVolume` is `Released`.
