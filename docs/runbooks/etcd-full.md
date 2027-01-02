---
description: "Runbook: etcd answers database space exceeded. Lodia frees its space by itself; find what fills it, delete that or raise the quota."
---

# etcd is full

Alert: [`LodiaEtcdSpaceNearQuota`](../operate/alerts.md#lodiaetcdspacenearquota), while more than 80% of the quota is in use, or was within the last ten minutes.
At the quota `DatastoreReady` and `Ready` say `SpaceExceeded`.

A full etcd takes only reads and deletes.
Every other change in the cluster fails with `database space exceeded`: its controllers stop, and no `Backup` or upgrade goes on.

Lodia frees by itself what is no longer in use: old versions of objects, and what you delete.
That takes from some seconds to a few minutes, longer with a slow disk, and then `Ready` is true again.
So act if `SpaceExceeded` stays, or comes back.

## 1. Find what fills it

```sh
kubectl --kubeconfig prod-eu.kubeconfig get --raw /metrics > metrics.txt

# the kinds of objects that take the most bytes
grep '^apiserver_resource_size_estimate_bytes' metrics.txt | sort -g -k2 | tail -5

# how many Events there are: the list above leaves them out, and a usual one takes under a kilobyte
grep '^apiserver_resource_objects.*"events"' metrics.txt

# what is written most often: etcd keeps the older versions of an object for some minutes, too
grep -E '^apiserver_request_total.*verb="(POST|PUT|PATCH|APPLY)"' metrics.txt | sort -g -k2 | tail -5
```

## 2. Stop it, and make room

- **Events:** limit them with [`eventRateLimit`](../guides/admission.md) in the `ControlPlane`, which works while etcd is full, too.
- **A controller that writes too much:** scale it down.
  A full etcd refuses that: do it as soon as `Ready` is true again.

Then delete what is not needed, for example all Events:

```sh
kubectl --kubeconfig prod-eu.kubeconfig delete events -A --all
```

At least a tenth of the quota has to go.
If `SpaceExceeded` stays for more than ten minutes after that, what is left has to fit three tenths of etcd's memory limit: 2.4 GiB of the default 8.

A full etcd refuses to delete a pod, a namespace or an object with a finalizer, since that begins with a write.

## 3. If all of it is needed, raise the quota

This is also the way for a new cluster whose restore says `SpaceExceeded`: its `Backup` fills its etcd, and nothing can be deleted there yet.

The quota is `etcd.quotaBackendBytes` in the `DatastoreClass`, and the class wants a disk of at least three times as much, and 4 GiB more.
Raise etcd's memory with it, in `etcd.resources`: make the [limit](../guides/components.md#memory-and-cpu) at least twice the quota.
Lodia does not grow the disks of running etcds: a cluster gets at most half of the disk that it has.

```sh
kubectl -n team-a get etcd prod-eu-etcd -o jsonpath='{.spec.etcd.quota} of {.spec.storageCapacity}{"\n"}'
```

The change reaches every cluster on the class, each in its window.
One that is not `Ready`, as a full one, or lacks a member of its etcd, has to be told to take it:

```sh
kubectl -n team-a annotate controlplane prod-eu --overwrite \
  lodia.io/maintain-requested-at="$(date -u +%FT%TZ)"
```

Its etcd restarts, and Lodia lets it take writes again.
