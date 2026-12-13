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
for s in cakey-cluster cakey-client cakey-front-proxy cakey-etcd cakey-tunnel \
  cakey-kubeconfig-requests client-ca sa-keys encryption-config; do
  yaml=$(kubectl -n team-a get secret "$cluster-$s" -o yaml --ignore-not-found)
  if [ -n "$yaml" ]; then printf '%s\n' "$yaml" > "$cluster-$s.yaml"; else echo "not copied: $cluster-$s"; fi
done
```

A Secret that is gone, or that you may not read, keeps its last copy, and the loop names it.
`cakey-tunnel` exists only behind a Gateway.

Do it every day, and once more when a [rotation](../guides/rotate-credentials.md) becomes `Prepared` and when it is `Completed`.
Keep only the newest copy: an older one brings back a CA that you have replaced.

Whoever has this copy has the cluster.
Encrypt it, and keep it outside the management cluster.

## What each one is for

| Secret | If it is lost for good |
|---|---|
| `encryption-config` | the Secrets in the cluster's etcd and in its snapshots cannot be read |
| `sa-keys` | the tokens of all pods stop working |
| `cakey-cluster` | every node joins again |
| `cakey-client` | [a rotation](../guides/rotate-credentials.md) replaces it |
| `cakey-etcd` | a new one takes its place, and the API is down for a minute or two |
| `cakey-front-proxy`, `cakey-tunnel` | a new one takes its place |
| `cakey-kubeconfig-requests` | Lodia makes a new one, and the kubeconfigs already handed out work until they expire |
| `client-ca` | Lodia writes it again, as long as the others are there |

To put them back, see [A CA key is lost](../runbooks/ca-key.md).

## The management cluster itself

Back up the etcd of the management cluster as well, with a snapshot and not with a tool that creates objects anew.
Lodia knows its objects by their UIDs, and after a restore with new ones it accepts neither the old volumes nor the `Backup`s.
