---
description: "Runbook: the encryption key of a hosted Kubernetes cluster is lost, or its file is an old copy, and what to do about Secrets that no key opens."
---

# The encryption key is lost

`CertificatesReady` says `KeyMissing`, and its message names the Secret `<cluster>-encryption-config`.
It is gone or damaged, or it is an old copy that lacks the key in the message.

A Secret in the cluster's etcd is lost without the key that wrote it.
So first [keep the API server's pods](ca-key.md): one that restarts may not start again.

The steps below use `uid` and `put` from [Put a Secret back](ca-key.md#put-a-secret-back).
They leave keys in the current folder: delete them afterwards, but not `$uid` with your copies.

## Put the newest file back

Take the first of these that there is, or if the message names a key, the first that holds it:

1. **A running API server pod** has the file as it was last: [read it](ca-key.md#encryption-config-and-sa-keys).
2. **[Your copy](../operate/ca-keys.md)** is at most a day old: `"$uid/prod-eu-encryption-config.yaml"`, and the folders `"$uid"/keys-…` have each one from before.
3. **The newest `Backup` of this very cluster** can lack the newest key:

    ```sh
    kubectl -n team-a get backups -o jsonpath=\
    '{range .items[?(@.status.sourceRef.uid=="'"$uid"'")]}{.status.completionTime} {.metadata.name}{"\n"}{end}' | sort | tail -1
    kubectl -n team-a get secret <backup>.encryption-config -o yaml > prod-eu-encryption-config.yaml
    ```

This prints the names of the keys in each:

```sh
find . -name prod-eu-encryption-config.yaml | while read -r file; do
  echo "$file"
  awk '$1=="encryption-config.yaml:"{print $2}' "$file" | base64 -d | grep -E 'name:|identity'
done
```

Put it back:

```sh
put prod-eu-encryption-config.yaml
```

`CertificatesReady` is true again within a minute, or names the next key that is missing.
If each of two files has a key that the other lacks, put the `providers` of both into one.

## When no copy has the key

The Secrets that it wrote are lost.
While they are there, nobody can list all Secrets, and from Kubernetes 1.36 on no API server starts, so delete them.
Only `identity` is no key, and nothing is lost: add it as the last provider.

```sh
kubectl -n team-a get secret prod-eu-encryption-config -o jsonpath='{.data.encryption-config\.yaml}' | base64 -d |
  awk '/^  resources:/{print "  - identity: {}"} {print}' > encryption-config.yaml
```

If you found no file at all, make one with a new key first:

```sh
cat > encryption-config.yaml <<EOF
apiVersion: apiserver.config.k8s.io/v1
kind: EncryptionConfiguration
resources:
- resources: [secrets]
  providers:
  - secretbox:
      keys:
      - name: key-$(date +%s)000000000
        secret: $(openssl rand -base64 32)
  - identity: {}
EOF
```

Put either one back:

```sh
kubectl -n team-a create secret generic prod-eu-encryption-config \
  --from-file=encryption-config.yaml --dry-run=client -o yaml > prod-eu-encryption-config.yaml
put prod-eu-encryption-config.yaml
```

### 1. List them

With [etcdctl](https://github.com/etcd-io/etcd/releases), and the name of the key from the message:

```sh
key=key-1798588800000000000
kubectl -n team-a get secret prod-eu-etcd-ca -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
kubectl -n team-a get secret prod-eu-apiserver-etcd-client -o jsonpath='{.data.tls\.crt}' | base64 -d > tls.crt
kubectl -n team-a get secret prod-eu-apiserver-etcd-client -o jsonpath='{.data.tls\.key}' | base64 -d > tls.key
kubectl -n team-a port-forward pod/prod-eu-etcd-0 2379 > port-forward.log &
sleep 3
etcd() { etcdctl --endpoints=https://localhost:2379 --cacert=ca.crt --cert=tls.crt --key=tls.key "$@"; }
etcd get --prefix /registry/secrets/ | LC_ALL=C grep -a -B1 "^k8s:enc:[a-z]*:v1:$key:" |
  LC_ALL=C grep -a '^/registry/secrets/' > lost.txt
cat lost.txt
```

Each line ends with the namespace and the name of a Secret.

### 2. Delete them

From Kubernetes 1.37 on, with a [kubeconfig](../guides/access.md) that has `ClusterAdmin`:

```sh
echo '{"apiVersion":"v1","kind":"DeleteOptions","ignoreStoreReadErrorWithClusterBreakingPotential":true}' > force.json
while IFS=/ read -r _ _ _ namespace name; do
  kubectl --kubeconfig prod-eu.kubeconfig delete -f force.json --raw "/api/v1/namespaces/$namespace/secrets/$name"
done < lost.txt
```

Before 1.37, or if no API server is ready, delete them in etcd itself:

```sh
while read -r secret; do etcd del "$secret"; done < lost.txt
```

### 3. Make them again

`CertificatesReady` is true again within five minutes, or names the next key: list that one's, too.
Then apply the manifests that the Secrets in `lost.txt` came from.
Kubernetes and Lodia make their own again.

## Afterwards

End the port-forward with `kill %1`, and [copy the keys](../operate/ca-keys.md) again.
