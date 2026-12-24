---
description: "Runbook: etcd answers database space exceeded, the NOSPACE alarm. Make room, defragment and clear the alarm."
---

# etcd is full

Alerts: [`LodiaEtcdSpaceNearQuota`](../operate/alerts.md#lodiaetcdspacenearquota) at 80%, and [`LodiaEtcdAlarm`](../operate/alerts.md#lodiaetcdalarm) with `NOSPACE` at the quota.

At the quota etcd takes only reads and deletes.
Every other change in the cluster fails with `database space exceeded`, its controllers stop, and no `Backup` or upgrade goes on.

## 1. Find what fills it

```sh
kubectl --kubeconfig prod-eu.kubeconfig get --raw /metrics |
  grep '^apiserver_resource_size_estimate_bytes' | sort -g -k2 | tail -5
```

Usually it is Events, or a controller that writes large objects again and again.
Stop that controller first.
If etcd is full already, it refuses that, too: do it right after step 4.

## 2. Delete what is not needed

Deletes still work, but not of a pod, a namespace or an object with a finalizer: those begin with a write.

```sh
kubectl --kubeconfig prod-eu.kubeconfig delete events -A --all
```

If nothing can go, go on all the same: old versions of objects fill etcd, too, and step 3 removes them.

## 3. Free the space

A delete leaves the old versions in etcd, and the alarm stays.
The pods of etcd have no `etcdctl`, so start one beside them, with this in `etcdctl.json`:

```json
{"env": [
  {"name": "ETCDCTL_ENDPOINTS", "value": "https://localhost:2379"},
  {"name": "ETCDCTL_CACERT", "value": "/var/etcd/ssl/ca/ca.crt"},
  {"name": "ETCDCTL_CERT", "value": "/var/etcd/ssl/client/tls.crt"},
  {"name": "ETCDCTL_KEY", "value": "/var/etcd/ssl/client/tls.key"}],
 "volumeMounts": [
  {"name": "etcd-ca", "mountPath": "/var/etcd/ssl/ca"},
  {"name": "etcd-client-tls", "mountPath": "/var/etcd/ssl/client"}]}
```

```sh
kubectl -n team-a debug prod-eu-etcd-0 -c etcdctl --profile=restricted \
  --image=gcr.io/etcd-development/etcd:v3.5.27 --custom=etcdctl.json -- etcdctl watch none
etcdctl() { kubectl -n team-a exec prod-eu-etcd-0 -c etcdctl -- etcdctl "$@"; }

etcdctl endpoint status --write-out=fields | grep Revision
etcdctl compact --physical --command-timeout=10m <revision>
etcdctl defrag --cluster --command-timeout=10m
```

Each member stops answering for a moment while it is defragmented.
To start the container once more, give it another name than `etcdctl`: under the old one the command does nothing.

## 4. Clear the alarm

```sh
etcdctl alarm disarm
etcdctl endpoint status --cluster --write-out=table
```

`Ready` is true again within two minutes.
If `NOSPACE` comes back, there is not enough room yet: delete more, or [raise the quota](#raise-the-quota).

## Raise the quota

It is `etcd.quotaBackendBytes` in the `DatastoreClass`, and the class wants a disk of at least twice as much.
Lodia does not grow the disks of running etcds: a cluster gets at most half of the disk that it has.

```sh
kubectl -n team-a get etcd prod-eu-etcd -o jsonpath='{.spec.etcd.quota} of {.spec.storageCapacity}{"\n"}'
```

The change reaches every cluster on the class, each in its window.
One that is not `Ready`, or lacks a member of its etcd, has to be told to take it:

```sh
kubectl -n team-a annotate controlplane prod-eu --overwrite \
  lodia.io/maintain-requested-at="$(date -u +%FT%TZ)"
```

The alarm stays here, too.
Once etcd has restarted, start `etcdctl` as in [step 3](#3-free-the-space), and clear it.

## A restore that stops

If a new cluster stays at `Restoring` with `etcd refuses the cleanup`, the `Backup` fills its etcd.
Raise the quota and clear the alarm as above, and Lodia goes on within a minute.
