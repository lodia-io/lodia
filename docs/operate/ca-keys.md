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
keys() { sed -n 's/^  encryption-config.yaml: //p' | base64 -d | grep -oE 'name: key-[0-9]+|identity: \{\}'; }
kubectl -n team-a wait controlplane/"$cluster" --timeout=1m \
  --for=jsonpath='{.status.conditions[?(@.type=="CertificatesReady")].status}'=True &&
mkdir -p "$uid" &&
for s in cakey-cluster cakey-client cakey-front-proxy cakey-etcd cakey-tunnel \
  cakey-kubeconfig-requests kubelet-signer sa-keys encryption-config; do
  copy=$uid/$cluster-$s.yaml
  yaml=$(kubectl -n team-a get secret "$cluster-$s" -o yaml --ignore-not-found)
  new=$(printf '%s\n' "$yaml" | keys || true)
  if [ -z "$yaml" ]; then echo "not copied: $cluster-$s"
  elif [ -f "$copy" ] && keys < "$copy" | grep -vxF "${new:-none}" > /dev/null; then
    echo "not copied: $cluster-$s lacks a key that its copy has"
  else printf '%s\n' "$yaml" > "$copy"; fi
done
```

While a key is lost or damaged, nothing is copied, so the last good copy stays.
A Secret that you may not read keeps its last copy, too, and the loop names it.
So does a file of encryption keys that lacks a key of its copy: it is an older one, as after the management cluster came back from a copy.
`cakey-tunnel` exists only behind a Gateway.

The folder is the cluster's UID: another cluster of the same name, in another namespace or made later, gets one of its own.

Do it every day, and once more when a [rotation](../guides/rotate-credentials.md) becomes `Prepared`, or `Completed` if it has no grace period.
With `EncryptionKey` and no grace period, do it as soon as the object's message says so.
If the script waits in vain for `CertificatesReady` then, mend first what that says.
Keep only the newest copy: an older one brings back a CA or a key that you have replaced.

Whoever has this copy has the cluster.
Encrypt it, and keep it outside the management cluster.

## What each one is for

| Secret | If it is lost for good |
|---|---|
| `encryption-config` | the Secrets in the cluster's etcd and in its snapshots cannot be read |
| `sa-keys` | [a rotation](../guides/rotate-serviceaccount-key.md) replaces it, and every ServiceAccount token stops working until a new one is issued |
| `cakey-cluster` | [a rotation](../runbooks/ca-key.md#cakey-cluster) replaces it, and within 30 days you replace every node |
| `cakey-client` | [a rotation](../guides/rotate-credentials.md) replaces it |
| `cakey-etcd`, `cakey-front-proxy`, `cakey-tunnel` | [a rotation](../guides/rotate-internal-cas.md) replaces them |
| `cakey-kubeconfig-requests` | Lodia makes a new one, and the kubeconfigs already handed out work until they expire |
| `kubelet-signer` | a new one takes its place after five minutes, as long as `client-ca` is there |

`client-ca` needs no copy: Lodia writes it again from the others.

To put them back, see [A CA key is lost](../runbooks/ca-key.md) and [The encryption key is lost](../runbooks/encryption-key.md).

## The management cluster itself

Back up the etcd of the management cluster as well, with a snapshot and not with a tool that creates objects anew.
Lodia knows its objects by their UIDs, and after a restore with new ones it accepts neither the old volumes nor the `Backup`s.
