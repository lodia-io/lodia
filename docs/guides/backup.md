# Back up a cluster

With a [bucket](../install/backups.md), Lodia saves every cluster by itself, and an etcd that loses its disk comes back from there.
A `Backup` is something else: a sealed copy of a moment you choose, from which [a new cluster can start](replace.md).
Lodia takes one before every minor upgrade.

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
So before you delete a cluster, [start another from its `Backup`](replace.md) and look at it.

## What it holds

It holds everything in the cluster's API.
It does not hold the data on your pods' volumes, nor the [CA keys](../operate/ca-keys.md).

Its encryption key stays in the management cluster as a Secret.
So the copy in the bucket alone is not enough: [back up the management cluster](../operate/ca-keys.md#the-management-cluster-itself), too.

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
