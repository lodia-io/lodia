---
description: "Runbook: etcd of a hosted cluster has no leader or lost its quorum. Bring the members back, or restore from a snapshot."
---

# etcd lost its quorum

Alert: [`LodiaEtcdNoLeader`](../operate/alerts.md#lodiaetcdnoleader).
`DatastoreReady` says `QuorumLost`.

Too few members of the cluster's etcd work to agree on a write.
The cluster's API is down, and its pods keep running.

A single member that restarts shows the same for a minute, and comes back by itself while its bucket answers.

## 1. See what the members do

```sh
kubectl -n team-a get pods -o wide -l app.kubernetes.io/part-of=prod-eu-etcd
```

## 2. Bring them back

Two working members of three are enough.

- **Their node is down:** bring it back.
  If it is gone for good, [let its pods go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost), and they start on another node if their disks can follow.
- **`OOMKilled` in their last state:** raise the memory limit in `etcd.resources` of the `DatastoreClass`, with its request.
  For the container `backup-restore` it is `etcd.sidecarResources`.
  Every other cluster on the class restarts its etcd for this, too, each in its window.
  Then let this cluster take it at once:

    ```sh
    kubectl -n team-a annotate controlplane prod-eu --overwrite \
      lodia.io/maintain-requested-at="$(date -u +%FT%TZ)"
    ```

    On a management cluster older than 1.37, also delete the pods that still run with the old limit.

- **A single one runs and does not become ready:** it starts only while its bucket answers, and the log of `backup-restore` says what is wrong.
  Mend the bucket or its credentials, and etcd starts by itself.
  Do not delete its disk for this: it holds what the bucket lacks.
- **All of them are ready:** etcd works, and Lodia cannot reach it.
  [Lodia's log](../operate/troubleshooting.md) says why after `list the etcd's members`; a network policy may stand between them.
- **`Pending`:** their events say what they wait for.
- **One disk is gone for good:** delete the claim and the pod of its member `<n>`, and of no other.
  The member starts on a new disk and fills up from the other two.
  A single one comes back from the bucket, as it was at the last snapshot.
  So [see first when that arrived](#3-if-two-of-three-disks-are-gone): without a snapshot or a bucket the cluster would start empty.

    ```sh
    kubectl -n team-a delete pvc prod-eu-etcd-prod-eu-etcd-<n> --wait=false
    kubectl -n team-a delete pod prod-eu-etcd-<n>
    ```

## 3. If two of three disks are gone

Start etcd again from its snapshots in the bucket.
The writes since the last snapshot are lost, but the nodes and the kubeconfigs stay.

**Without a bucket, stop here:** the disk that is left is the last copy.

First see when a snapshot last arrived, and in the bucket that there is a `Full-…` file under this `prefix`:

```sh
kubectl -n team-a get lease prod-eu-etcd-full-snap prod-eu-etcd-delta-snap \
  -o jsonpath='{range .items[*]}{.metadata.name} {.spec.renewTime}{"\n"}{end}'
kubectl -n team-a get controlplane prod-eu -o jsonpath='{.status.snapshots}{"\n"}'
```

Keep the old disks, and delete them yourself once all is well:

```sh
for n in 0 1 2; do
  pv=$(kubectl -n team-a get pvc prod-eu-etcd-prod-eu-etcd-$n -o jsonpath='{.spec.volumeName}')
  kubectl patch pv "$pv" --type merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
done
```

Go on only if the disk that is left says `patched`: the next commands delete its claim.

Stop etcd, and make it forget its members:

```sh
kubectl -n team-a annotate etcd prod-eu-etcd druid.gardener.cloud/suspend-etcd-spec-reconcile=
kubectl -n team-a scale statefulset prod-eu-etcd --replicas=0
kubectl -n team-a wait pod -l app.kubernetes.io/name=prod-eu-etcd --for=delete --timeout=10m
kubectl -n team-a delete pvc prod-eu-etcd-prod-eu-etcd-0 prod-eu-etcd-prod-eu-etcd-1 prod-eu-etcd-prod-eu-etcd-2
kubectl -n team-a delete lease prod-eu-etcd-0 prod-eu-etcd-1 prod-eu-etcd-2
kubectl -n team-a get configmap prod-eu-etcd-config -o yaml |
  sed -e '/prod-eu-etcd-[12]:$/d' -e '/- https:..prod-eu-etcd-[12]\./d' -e 's/,prod-eu-etcd-[12]=[^,]*//g' |
  kubectl replace -f -
```

If the `wait` runs out, a pod sits on a lost node: [let it go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost), and begin again at the `wait`.

Start one member, which restores itself, and then let etcd-druid add the other two:

```sh
kubectl -n team-a scale statefulset prod-eu-etcd --replicas=1
kubectl -n team-a rollout status statefulset prod-eu-etcd --timeout=30m
kubectl -n team-a annotate etcd prod-eu-etcd druid.gardener.cloud/suspend-etcd-spec-reconcile-
kubectl -n team-a annotate etcd prod-eu-etcd druid.gardener.cloud/operation=reconcile
kubectl -n team-a wait controlplane/prod-eu --for=jsonpath='{.status.datastore.readyReplicas}'=3 --timeout=30m
```

The other way is to [replace the cluster](../guides/replace.md) with its newest `Backup`, after which the nodes join again.

## 4. After a restore, see that the rest restarted

The API server does not know that etcd went back in time, so it goes on showing objects that are gone.
Lodia notices that and restarts it, and then the controller manager and the scheduler.
Look two minutes after `DatastoreReady` is true again:

```sh
kubectl -n team-a get controlplane prod-eu -o jsonpath='{.status.memberRestore}'
```

Once `completionTime` is there, all three have restarted.
If it does not come within ten minutes, the message of `Progressing`, `CertificatesReady` or `APIServerReady` says what holds the restart up: mend that.
If none does, an old pod sits on a lost node: [let it go](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost).

If `detectionTime` is missing or older than this loss, Lodia has not noticed.
Restart the three yourself, in the same order:

```sh
kubectl -n team-a rollout restart deployment/prod-eu-kube-apiserver
kubectl -n team-a rollout status deployment/prod-eu-kube-apiserver
kubectl -n team-a wait deployment/prod-eu-kube-apiserver --for=jsonpath='{.status.terminatingReplicas}'=0 --timeout=2m
kubectl -n team-a rollout restart deployment/prod-eu-kube-controller-manager deployment/prod-eu-kube-scheduler
```

The `wait` lets the old API servers end, since for a while they still answer with objects that are gone.
If it runs out, one of them sits on a lost node: go on with the last command.

Tell the cluster's owner what was lost.
The controllers in the cluster and the kubelets go on with what they knew until they restart.
A disk or a load balancer made in those minutes may be left over.
