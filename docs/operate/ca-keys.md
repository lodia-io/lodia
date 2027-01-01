---
description: "Back up the CA keys and the encryption key of hosted Kubernetes clusters, and why an etcd backup does not hold them."
---

# Keep the CA keys

A [`Backup`](../guides/backup.md) holds what is in a cluster, but not the keys that its nodes and people trust.
Those are Secrets in the management cluster.
If they are lost, every node has to join again, and some losses destroy data.
Most of them Lodia never makes again by itself.
So never delete them, and keep a copy somewhere else.

## Copy them

```sh
umask 077
cluster=prod-eu
uid=$(kubectl -n team-a get controlplane "$cluster" -o jsonpath='{.metadata.uid}')
kubectl -n team-a wait controlplane/"$cluster" --timeout=1m \
  --for=jsonpath='{.status.conditions[?(@.type=="CertificatesReady")].status}'=True &&
mkdir -p "$uid" && missed= &&
for s in ca-bundle client-ca front-proxy-ca cakey-cluster cakey-client cakey-front-proxy \
  cakey-etcd cakey-kubeconfig-requests kubelet-signer sa-keys encryption-config; do
  kubectl -n team-a get secret "$cluster-$s" -o yaml > "$uid/$s.new" && mv "$uid/$s.new" "$uid/$cluster-$s.yaml" ||
    { echo "not copied: $cluster-$s"; missed=yes; }
done &&
file=$uid/$cluster-encryption-config.yaml &&
keys=$uid/keys-$(grep '^  encryption-config.yaml:' "$file" | cksum | cut -d ' ' -f 1) &&
mkdir -p "$keys" && cp "$file" "$keys/new" && mv "$keys/new" "$keys/$cluster-encryption-config.yaml" &&
[ -z "$missed" ]
```

While a key is lost or damaged, nothing is copied, so the last good copy stays.
A Secret that cannot be read or written keeps its last copy, too, and the loop names it.

The folder is the cluster's UID, so another cluster of the same name gets one of its own.

Do it every day, and have a run that fails reported: cron itself only mails what a run prints.
A cluster that you have just made or restored has no copy until you run this.
Do it once more when a [rotation](../guides/rotate-credentials.md) becomes `Prepared`, or `Completed` if it has no grace period.
With `EncryptionKey` and no grace period, do it as soon as the object's message says so.
If the script waits in vain for `CertificatesReady` then, mend first what that says.
Keep every folder `keys-…`: once the management cluster has come back from a copy, only an older one may have the encryption key that wrote last.
Of the rest keep only the newest copy: an older one brings back a CA or a key that you have replaced.

Whoever has this copy has the cluster.
Encrypt it, and keep it outside the management cluster.
If it leaks, [rotate everything](../guides/rotate-credentials.md#everything-leaked).

## What each one is for

| Secret | If it is lost for good |
|---|---|
| `encryption-config` | the Secrets in the cluster's etcd and in its snapshots cannot be read |
| `sa-keys` | [a rotation](../runbooks/ca-key.md#encryption-config-and-sa-keys) replaces it, and every ServiceAccount token stops working until a new one is issued |
| `cakey-cluster` | [a rotation](../runbooks/ca-key.md#cakey-cluster) replaces it, and within 30 days you replace every node |
| `cakey-client` | [a rotation](../runbooks/ca-key.md#cakey-client) replaces it |
| `cakey-etcd`, `cakey-front-proxy` | [a rotation](../runbooks/ca-key.md#cakey-etcd-and-cakey-front-proxy) replaces them |
| `cakey-kubeconfig-requests` | Lodia makes a new one, and the kubeconfigs already handed out work until they expire |
| `kubelet-signer` | a new one signs after five minutes or more, as long as `client-ca` is there |
| `ca-bundle`, `client-ca`, `front-proxy-ca` | Lodia writes them again from the keys; [after a restore](#the-management-cluster-itself) their copies say which keys are the newest |

A rotation replaces what is lost only with [`ifLost: Replace`](../runbooks/ca-key.md#without-a-copy).

To put them back, see [A CA key is lost](../runbooks/ca-key.md) and [The encryption key is lost](../runbooks/encryption-key.md).

## The management cluster itself

Back up the etcd of the management cluster as well, with a snapshot and not with a tool that creates objects anew.
Lodia knows its objects by their UIDs: with new ones it accepts neither the old volumes nor the `Backup`s.
Restore it [with a bumped revision, and mark that compacted](https://etcd.io/docs/v3.6/op-guide/recovery/#restoring-with-revision-bump), or controllers go on with what they had cached.

After a restore every cluster has the keys of that snapshot, and nothing says so.
Each key that you have rotated since is back, also for a thief.
If the cluster CA or the kubelet signer has changed since, the machines that joined meanwhile are cut off.

If the snapshot is younger than your newest copies, it has the newest keys: leave these steps out, and copy the keys again.
Otherwise bring your newest copies back:

1. Before you restore, stop the daily copy, or it writes over your newest copies.
2. Stop Lodia as soon as the API answers.
   The clusters run on without it:

    ```sh
    kubectl -n lodia-system scale deployment/lodia --replicas=0
    ```

3. If you have rotated a credential twice since the snapshot, delete the older `CredentialRotation`, or Lodia rotates it once more.
4. In the folder of your copies, put each cluster's newest ones back, with `uid` and `put` from [the runbook](../runbooks/ca-key.md#put-a-secret-back):

    ```sh
    replaced=$(mktemp -d replaced.XXXXXX) &&
    for s in ca-bundle client-ca front-proxy-ca encryption-config sa-keys \
      cakey-cluster cakey-client cakey-front-proxy cakey-kubeconfig-requests kubelet-signer; do
      if [ -f "$uid/prod-eu-$s.yaml" ]; then
        kubectl -n team-a get secret "prod-eu-$s" --ignore-not-found -o yaml > "$replaced/prod-eu-$s.yaml" &&
          put "$uid/prod-eu-$s.yaml"
      else echo "no copy: prod-eu-$s"; fi
    done
    ```

    Repeat it until nothing fails.
    What they replace is then in folders `replaced.…`.
    Keep these like `keys-…`: they alone have an encryption key that Lodia made since the restore.

    The CA of etcd stays that of the snapshot, since no node or person trusts it.
    If you have rotated it since, [do so again](../guides/rotate-etcd-ca.md) at the end.

5. Start Lodia with as many replicas as before, and the daily copy once `CertificatesReady` is true:

    ```sh
    kubectl -n lodia-system scale deployment/lodia --replicas=2
    ```
