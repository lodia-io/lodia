# No encryption key ever leaves its file

Decided 2026-12-30.

## Decision

`<cp>-encryption-config` holds the file of kube-apiserver's encryption keys, of which the first entry writes and all read.
**No write of Lodia's takes a key or `identity` out, as long as the cluster lives.**

PKI has one rule for a [`CredentialRotation`](rotations-run-from-secrets.md), for another `spec.apiServer.encryption.provider` and for a cluster from a `Backup`:

- **The target** is the newest key of the provider in `spec` that is newer than `rotation-after`, or a new one.
  With `identity` it is `identity`.
- **If the file lacks it, it is added last.**
- **If it is not first, it is put first**, once its grace is over and every API server has loaded the file.

`rotation-after` stands beside the file, and names the newest key when an object was recorded.
It is a name and no time, since the clocks of the object and of the operator differ.

The grace is how long the new key lies unused, so that [the daily copy](../operate/ca-keys.md) has it before anything depends on it.
It is 25 hours, or as long as an object says.
Where `CertificatesReady` was False for more than a minute it begins anew, since nothing is copied then, but a 0 waits for no copy.

A cluster that has run no API server yet has its own key in front at once.

**A reconciler beside PKI has the old Secrets written again,** and reports in `status.encryption`:

- **Whether every API server has loaded the file:** each pod says by a metric [which file it runs with](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/metrics/metrics.go#L58-L65).
  That counts once all have shown it at each question for five minutes.
- **Which key each Secret needs:** its value in etcd begins with `k8s:enc:<provider>:v1:<key>:`, and Lodia keeps the key's name alone.
  It looks at once when the file is new, after the five minutes, and then daily.

What is not on the first key is written again by an empty patch, which the API server [stores for that reason alone](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go#L562).

**A Secret on a key that the file lacks means that the file is an old copy.**
Then `CertificatesReady` is False and names the key, and nothing is rotated.
A `Backup` takes its keys only from a file that a look has found complete.

## Why

- Lodia cannot know that nobody needs a key: snapshots, `Backup`s and copies of the management cluster are out of its sight.
- In a model every rule that took keys out lost Secrets, mostly after the management cluster came back from a copy.
- A key takes 126 bytes, and 8,000 of them delay a start by 0.07 s.
- A leaked key that stays opens nothing that the thief cannot open with their own copy.
- A server without the new key answers 500 for what that key wrote, so Lodia waits for every pod.

## Rejected

- **The old key leaves once every Secret is written again**, as in [Kubernetes' own steps](https://kubernetes.io/docs/tasks/administer-cluster/encrypt-data/#rotating-a-decryption-key) and [k3s](https://github.com/k3s-io/k3s/blob/v1.37.4%2Bk3s1/pkg/server/handlers/secrets-encrypt.go#L425-L435).
  A snapshot from before then needs an older file.
- **It leaves after two days, or with the tenth rotation:** the first lost Secrets too, and the second first runs after years.
- **Kubernetes' own rewriting**, `StorageVersionMigration`: it is on by default [only from 1.37](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/features/kube_features.go#L2198-L2202).
  It looks at no quota of etcd and [ends at the first Secret](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/storageversionmigrator/storageversionmigrator.go#L341-L352) that a webhook refuses.

## Consequences

- The newest copy of the Secret opens every snapshot of the cluster, also for a thief.
- With a grace of 0, a management cluster back from a copy of before loses what the new key wrote, unless a pod or the owner still has the file.
- One Secret that a webhook refuses holds a rotation open.
  The next one starts once the first object is deleted and its key writes.
- Each Secret written again takes room in etcd until the next compaction, so Lodia stops at nine tenths of the quota.
  Large Secrets can still fill an etcd whose free pages are scattered, and [that is mended](free-a-full-etcd.md).
- Without that metric, which is alpha, rotations would wait.
- A pod that comes with the older file between two questions, or after the last, writes with the key before.
  The next daily look has those Secrets written again.

## Code

- `internal/controller/pki/encryptionkey.go` — the record and its steps, which `encryptionwalk_test.go` walks.
- `internal/controller/datastore/encryption.go` — the look and the writing.
- `internal/encryptionkeys` — the file, the key of a value, and when to look.
