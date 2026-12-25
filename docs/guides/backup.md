---
description: "Take a sealed etcd backup of one hosted Kubernetes cluster with a Backup object, and see that it can be restored."
---

# Back up a cluster

With a [bucket](../install/backups.md), Lodia saves every cluster by itself, [proves once a day that it restores](../concepts/rehearsed-restores.md), and an etcd that loses its disk [comes back from there](../concepts/etcd.md#when-a-member-is-lost).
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
kubectl -n team-a wait backup/prod-eu-before-migration --for=condition=Ready --timeout=30m
```

Before it is `Ready`, Lodia restores its copy in a pod, and checks that its seal came back and that a restore's cleanup of it succeeds.
If it fails, it stays failed: read its message and create another.

Its message says `not rehearsed` where that check could not run within a day: rehearsals are off, the cluster moved or is gone, or the pod never answered.
Such a `Backup` is `Ready` all the same.
Before you delete a cluster with only such a `Backup`, [start another from it](replace.md) and look at it.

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
Lodia starts no cluster from such a copy.
On `GCS`, `ABS` and `Swift` the copy always stays, and you delete it yourself.

The deletion waits for a cluster that still starts from the `Backup`, and the conditions name that cluster.

The ones from before an upgrade stay until you delete them, even after their cluster is gone.
