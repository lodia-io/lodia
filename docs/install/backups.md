---
description: "Back up the etcd of every hosted cluster to a bucket all the time: S3, GCS, Azure or Swift, with credentials and retention."
---

# Store backups

With a bucket, Lodia saves the etcd of every cluster all the time: everything once a day, the changes every five minutes.
An etcd that loses its only disk comes back from there once you [delete its claim](../runbooks/etcd-quorum.md#2-bring-them-back), and only the last few minutes are lost.

## Give a class a bucket

Put the credentials into a Secret in Lodia's namespace:

```sh
kubectl -n lodia-system create secret generic s3-backups \
  --from-literal=accessKeyID=<key> \
  --from-literal=secretAccessKey=<secret> \
  --from-literal=region=eu-central-1
```

If clusters use the class already, first try the bucket with a class and a cluster of its own, until `BackupReady` is true, about half an hour.
The change restarts their etcds, and a single one does not start while the bucket refuses it or cannot be reached.

Then name the bucket in the `DatastoreClass`:

```yaml
spec:
  backup:
    store:
      provider: S3
      bucket: lodia-backups
      region: eu-central-1
      endpoint: https://s3.example.com   # for a store other than AWS
      secretRef: {name: s3-backups, namespace: lodia-system}
```

`provider` is `S3`, also for compatible stores, or `GCS`, `ABS` for Azure, or `Swift`.
The Secret's keys differ for each: etcd-backup-restore has [an example of every one](https://github.com/gardener/etcd-backup-restore/tree/v0.46.0/example/storage-provider-secrets).

| Setting of `spec.backup` | Default | Meaning |
|---|---|---|
| `fullSnapshotSchedule` | `0 0 * * *` | when everything is saved |
| `deltaSnapshotPeriodSeconds` | `300` | how often the changes are, and so how much a restore can lose |
| `retention.fullSnapshots` | `7` without `retention` | how many full ones stay, the newest; a `Backup`, a change of etcd's image or members and [the recovery of a full etcd](../concepts/etcd.md#space) take one, too |

Once a day Lodia [restores the snapshots of every cluster](../concepts/rehearsed-restores.md), and `BackupReady` says whether that worked.
The alert [`LodiaBackupNotReady`](../operate/alerts.md#lodiabackupnotready) fires when it did not, or when snapshots stop arriving.
With `deltaSnapshotPeriodSeconds: 0` a restore loses up to a day, and `BackupReady` notices a missing snapshot only an hour after the schedule.

An S3 store needs a `region`, even one that has none of its own.
For most compatible stores, add `s3ForcePathStyle=true` to the Secret.
Lodia uses the keys in this Secret and nothing else, so a role of the machine does not help.

A bucket on a private address needs a rule in [`network.storeEgress`](../operate/namespaces.md#what-the-pods-may-reach).
Lodia's own pods have to reach it, too.

## What the credentials must allow

Reading, writing and deleting objects, and listing the bucket.
On S3 also these, or etcd does not start, or does not come back from its snapshots:

- `s3:GetBucketVersioning`;
- if the bucket keeps versions, or ever did: `s3:ListBucketVersions`, `s3:GetObjectVersion` and `s3:DeleteObjectVersion`.

To clean up after deleted clusters, Lodia needs `s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload` as well.

An object lock on the bucket stops that clean-up.
Let no lifecycle rule delete from this bucket: the copies of `Backup`s lie under `<prefix>/<namespace UID>/backups/` and exist nowhere else.

These credentials reach the snapshots of every cluster on the class, so [guard them](../concepts/security.md).

## Change the credentials

1. Create a new Secret with new keys of the same account, and point `secretRef` at it.
   Every cluster that is not paused gets them at once, and nothing restarts.
   An edit of the old Secret can go unnoticed for an hour.
2. Wait until the container `backup-restore` of every cluster's etcd logs, after your change, `Updated the snapstore object with new credentials` and then `Successfully saved delta snapshot`.
   With `deltaSnapshotPeriodSeconds: 0` it is a `full snapshot`, up to a day later.
   It logs the same after every start, so look at the time.
   Of three members only the one that leads logs it.
3. Revoke the old keys.

Keys of another account mean another store, even under the same bucket name.
Never change the account while the deletion of a cluster waits for the bucket: the snapshots would stay for good.

## Move to another bucket

[Try the new bucket](#give-a-class-a-bucket) first, then change `bucket`, `prefix` or `endpoint` in the class.
Each cluster moves in its [maintenance window](../guides/upgrade-kubernetes.md#maintenance-windows): its `status.snapshots` then names the new place, and its etcd restarts.
A `Backup` meanwhile waits until every member saves to the new place.

Lodia forgets the old bucket.
Keep it and its keys until `BackupReady` of every cluster is true and its message names the new place.
A `Backup` from before the move needs both longer: only a class of its own that names the old bucket restores it.
With trial restores turned off, `BackupReady` says nothing about the new bucket.
Look there for a file `Full-…` under the `prefix` of each cluster's `status.snapshots`.
A cluster that has not moved saves to the old one alone, and a single etcd does not start without it.
Then delete the old snapshots yourself, but never what is under `<prefix>/<namespace UID>/backups/` while its `Backup` exists.
