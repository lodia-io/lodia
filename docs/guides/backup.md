# Back up and restore

With a [bucket](../install/backups.md), Lodia saves every cluster by itself, and an etcd that loses its disk comes back from there.
A `Backup` is something else: a sealed copy of a moment you choose, from which a new cluster can start.
Lodia takes one before every minor upgrade.

## Take a Backup

```yaml
apiVersion: lodia.io/v1alpha1
kind: Backup
metadata:
  name: prod-eu-before-migration
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
```

```sh
kubectl -n team-a wait backup/prod-eu-before-migration --for=condition=Ready --timeout=15m
```

If it fails, it stays failed: read its message and create another.
Rarely, one that is `Ready` does not restore either, when etcd's compaction ran beside it.
So before you delete a cluster, start another from its `Backup`, as below, and look at it.

It holds everything in the cluster's API.
It does not hold the data on your pods' volumes, nor the [CA keys](../operate/ca-keys.md).

Its encryption key stays in the management cluster as a Secret.
So the copy in the bucket alone is not enough: [back up the management cluster](../operate/ca-keys.md#the-management-cluster-itself), too.

## Replace a cluster

A running cluster cannot go back in time.
Instead, a new one starts from the `Backup` and takes the place of the old one, with the same objects, volumes and load balancers.
Two such clusters must never work at once.
So the new one answers requests, but its controllers wait until the old one is gone and you release it.

1. Create it in the same namespace, with the same minor version, address ranges and cluster domain.
   Its `DatastoreClass` needs the same bucket and a quota that is not smaller:

    ```yaml
    spec:
      restoreFrom:
        backupRef: {name: prod-eu-before-migration}
    ```

2. Look at it, through a port-forward, since the old cluster may still hold the endpoint:

    ```sh
    kubectl -n team-a get secret prod-eu-2-admin-kubeconfig \
      -o jsonpath='{.data.kubeconfig}' | base64 -d > new.kubeconfig
    kubectl -n team-a port-forward service/prod-eu-2-kube-apiserver 6443:443 &
    k() { kubectl --kubeconfig new.kubeconfig --server https://127.0.0.1:6443 "$@"; }
    k get namespaces
    ```

3. [Delete](delete.md) the old cluster.
   If it runs on another management cluster, stop it there: Lodia does not see it.
4. [Make it safe](#before-you-release-it) to let the controllers go.
5. Release it:

    ```sh
    kubectl -n team-a patch controlplane prod-eu-2 --type merge \
      -p '{"spec":{"restoreFrom":{"release":"Released"}}}'
    ```

6. Run `kubeadm reset` on every old node, or switch it off: until then its pods run on and write to the same volumes.
   Then [join the nodes](join-nodes.md) and hand out new kubeconfigs: the new cluster has new CAs.

If the old cluster is already lost, only step 3 falls away: its disks, load balancers and DNS records are still there.

## Before you release it

The moment the controllers start, they tidy up what the old cluster left, and some of that lives outside: disks, load balancers, DNS records.
The message of `ControllersLeading` counts what they will act on.

First save what you will bring back at the end, with the `k` from above:

```sh
k get pv,cronjobs,deployments,daemonsets,statefulsets,validatingwebhookconfigurations,mutatingwebhookconfigurations \
  -A -o yaml > before.yaml
k get volumesnapshotcontents -o yaml > snapshots.yaml
```

Then, in this order:

1. Delete the webhooks that call a URL, and those that fail closed: without nodes they refuse the next steps.

    ```sh
    k get validatingwebhookconfigurations,mutatingwebhookconfigurations -o jsonpath=\
    '{range .items[*]}{.kind}/{.metadata.name}:{range .webhooks[*]} [{.failurePolicy} {.clientConfig.url}]{end}{"\n"}{end}'
    ```

2. Delete the controllers that act on your cloud with credentials of their own, such as a cloud controller manager, CSI drivers and external-dns.
   The message does not count them.
3. Keep every disk and snapshot, and stop the CronJobs:

    ```sh
    k get pv -o name | while read -r pv; do
      k patch "$pv" --type merge -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'; done
    k get volumesnapshotcontents -o name | while read -r content; do
      k patch "$content" --type merge -p '{"spec":{"deletionPolicy":"Retain"}}'; done
    k get cronjobs -A --no-headers | while read -r ns name rest; do
      k -n "$ns" patch cronjob "$name" --type merge -p '{"spec":{"suspend":true}}'; done
    ```

4. Delete the claims that still wait for a disk, or they may get one of the old cluster:

    ```sh
    k get pvc -A --no-headers | awk '$3 == "Pending" {print $1, $2}' | while read -r ns name; do
      k -n "$ns" delete pvc "$name" --wait=false; done
    ```

Until the release, delete no namespace and no Service of type `LoadBalancer`.
Once the nodes are back, put everything back as `before.yaml` has it.

## Clone a cluster

To run a copy beside the original, use [Velero](https://velero.io/) and not `restoreFrom`.

1. Create an ordinary cluster and join its nodes.
2. Install Velero in both, with its node agent and the same bucket, read-only in the copy.
3. Back up the original while running pods mount all its volumes.
   Of any other the copy gets an empty one or, under `Retain`, the original's own disk:

    ```sh
    velero backup create prod-eu --include-cluster-resources=true --default-volumes-to-fs-backup \
      --exclude-namespaces kube-system,kube-public,kube-node-lease \
      --exclude-resources certificatesigningrequests.certificates.k8s.io,podcertificaterequests.certificates.k8s.io
    ```

4. Restore it in the copy, but leave out what acts outside the cluster, such as external-dns.
   In the copy it would start at once and change the original's records:

    ```sh
    velero restore create --from-backup prod-eu --exclude-namespaces external-dns
    ```

5. Install those controllers anew, with credentials and an owner ID of their own.

## Delete a Backup

Deleting a `Backup` deletes its copy in the bucket, so it needs a confirmation:

```sh
kubectl -n team-a annotate backup prod-eu-before-migration --overwrite lodia.io/deletion-confirmed=true
kubectl -n team-a delete backup prod-eu-before-migration
```

To keep the copy, annotate it with `lodia.io/keep-snapshots=true` first, and save the Secret `<backup>.encryption-config`, which goes with the `Backup`.
Lodia starts no cluster from such a copy any more.
On `GCS`, `ABS` and `Swift` the copy always stays, and you delete it yourself.

The ones from before an upgrade stay until you delete them, even after their cluster is gone.
