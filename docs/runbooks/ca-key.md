---
description: "Runbook: the CA key of a hosted Kubernetes cluster is missing or unreadable, or Lodia is down and you need a kubeconfig."
---

# A CA key is lost

`CertificatesReady` says `CAMissing` or `SecretUnreadable`, and its message names the Secret.

The cluster goes on working, but nothing that the lost CA signs is renewed, and no change of `spec` reaches its API server, controller manager or scheduler.
Lodia makes no new key by itself.

**Until the Secrets are back, restart no API server pod and drain no node under one.**
A running pod may hold the last copy of a key.
This keeps them there, also when their node falls silent:

```sh
for pod in $(kubectl -n team-a get pods -o name \
  -l lodia.io/control-plane=prod-eu,app.kubernetes.io/name=kube-apiserver); do
  kubectl -n team-a annotate "$pod" --overwrite cluster-autoscaler.kubernetes.io/safe-to-evict=false
  kubectl -n team-a patch "$pod" --type json \
    -p '[{"op":"add","path":"/spec/tolerations/0","value":{"operator":"Exists","effect":"NoExecute"}}]'
done
```

Afterwards `kubectl -n team-a rollout restart deployment/prod-eu-kube-apiserver` undoes this.

## Put a Secret back

These take a Secret from a file of its name and make it this cluster's again:

```sh
umask 077
uid=$(kubectl -n team-a get controlplane prod-eu -o jsonpath='{.metadata.uid}')
put() {
  owner='{"metadata":{"name":"'"$(basename "$1" .yaml)"'","uid":null,"resourceVersion":null,
    "creationTimestamp":null,"managedFields":null,"finalizers":null,
    "deletionTimestamp":null,"deletionGracePeriodSeconds":null,
    "annotations":{"kubectl.kubernetes.io/last-applied-configuration":null},
    "labels":{"lodia.io/control-plane":"prod-eu"},
    "ownerReferences":[{"apiVersion":"lodia.io/v1alpha1","kind":"ControlPlane",
      "name":"prod-eu","uid":"'"$uid"'","controller":true}]},"immutable":null}'
  kubectl patch --local -f "$1" --type merge -p "$owner" -o yaml |
    kubectl apply --server-side --force-conflicts -f -
}
```

With [your copies](../operate/ca-keys.md), this is all:

```sh
put "$uid/prod-eu-encryption-config.yaml"
put "$uid/prod-eu-sa-keys.yaml"
put "$uid/prod-eu-cakey-cluster.yaml"
```

Put back only what is missing: first `encryption-config`, then `sa-keys`, then the CA keys, then `kubelet-signer`.

`CertificatesReady` is true again within a minute, or six without a copy of `kubelet-signer`.

## Without a copy

These steps leave the cluster's keys in the current folder: delete them afterwards.

### encryption-config

Without it, every Secret in the cluster is lost.
The newest `Backup` of this very cluster has it:

```sh
kubectl -n team-a get backups -o jsonpath=\
'{range .items[?(@.status.sourceRef.uid=="'"$uid"'")]}{.status.completionTime} {.metadata.name}{"\n"}{end}' | sort | tail -1
kubectl -n team-a get secret <backup>.encryption-config -o yaml > prod-eu-encryption-config.yaml
put prod-eu-encryption-config.yaml
```

### encryption-config and sa-keys

A running API server pod has both.
Read them through a debug container, with this in `read.json`:

```json
{"securityContext": {"runAsUser": 65532}, "volumeMounts": [
  {"name": "encryption", "mountPath": "/etc/lodia/encryption", "readOnly": true},
  {"name": "sa-keys", "mountPath": "/keys", "readOnly": true}]}
```

```sh
pod=$(kubectl -n team-a get pods -o name --field-selector=status.phase=Running \
  -l lodia.io/control-plane=prod-eu,app.kubernetes.io/name=kube-apiserver | head -1)
kubectl -n team-a debug "$pod" -c read --image=busybox:1.37 --profile=restricted --custom=read.json -- sleep 600
kubectl -n team-a wait "$pod" --timeout=2m \
  --for=jsonpath='{.status.ephemeralContainerStatuses[?(@.name=="read")].state.running}' &&
kubectl -n team-a exec "$pod" -c read -- cat /etc/lodia/encryption/encryption-config.yaml > encryption-config.yaml &&
kubectl -n team-a exec "$pod" -c read -- cat /keys/signing.key > signing.key &&
kubectl -n team-a create secret generic prod-eu-encryption-config \
  --from-file=encryption-config.yaml --dry-run=client -o yaml > prod-eu-encryption-config.yaml &&
kubectl -n team-a create secret generic prod-eu-sa-keys \
  --from-file=signing.key --dry-run=client -o yaml > prod-eu-sa-keys.yaml
```

Look into both files, then `put` them back.
An empty one would reach the running pods, too, and replace the last copy.

To start the container again, give it another name than `read` in every line, or the command does nothing.

If no pod runs, only a new `sa-keys` helps.
Every ServiceAccount token stops working.
Pods get new ones within a day, and Lodia replaces those of [components](../guides/access.md#for-a-component) within ten minutes.
Others must be asked for again.
To make the new `sa-keys`:

```sh
openssl genrsa -out signing.key 2048
kubectl -n team-a create secret generic prod-eu-sa-keys \
  --from-file=signing.key --dry-run=client -o yaml > prod-eu-sa-keys.yaml
put prod-eu-sa-keys.yaml
```

### cakey-client

[Rotate it](../guides/rotate-credentials.md#a-leaked-kubeconfig) with `credential: ClientCA`.
The nodes stay.

### cakey-cluster

If the management cluster was lost, make no new CA: restore [its etcd](../operate/ca-keys.md#the-management-cluster-itself).

A rotation replaces the CA, and gives you up to 30 days to replace every node and kubeconfig.
If `CertificatesReady` says that it cuts them off at once, first read what the message names [from a running pod](#encryption-config-and-sa-keys):

| Secret | Pods of | Volume | Files |
|---|---|---|---|
| `prod-eu-apiserver-serving` | `kube-apiserver` | `serving` | `tls.crt`, `tls.key` |
| `prod-eu-ca-bundle` | `kube-controller-manager` | `ca-bundle` | `ca.crt` |

Then put it back:

```sh
# prod-eu-apiserver-serving, of the type kubernetes.io/tls
kubectl -n team-a create secret tls prod-eu-apiserver-serving \
  --cert tls.crt --key tls.key --dry-run=client -o yaml > prod-eu-apiserver-serving.yaml
put prod-eu-apiserver-serving.yaml

# prod-eu-ca-bundle
kubectl -n team-a create secret generic prod-eu-ca-bundle \
  --from-file=ca.crt --dry-run=client -o yaml > prod-eu-ca-bundle.yaml
put prod-eu-ca-bundle.yaml
```

1. [Rotate it](../guides/rotate-cluster-ca.md).
2. After some 20 minutes the object is `Prepared`.
   Set `spec.health.holdControllerManager: false` and replace what its message names.
3. See [which nodes are left](../guides/rotate-cluster-ca.md#which-nodes-still-trust-the-old-ca).
4. If none is, lower `gracePeriodSeconds` to 0.
5. Once it is `Completed`, set `holdControllerManager` back.

If the key turns up meanwhile, put it back: that is all.

### cakey-front-proxy and cakey-tunnel

Make a new CA, for the tunnel with `ca=cakey-tunnel` in the first line:

```sh
ca=cakey-front-proxy
openssl ecparam -name prime256v1 -genkey -noout -out tls.key
printf '[req]\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n' > ca.cnf
openssl req -x509 -new -key tls.key -days 10950 -subj "/CN=$ca" -config ca.cnf -out tls.crt
kubectl -n team-a create secret tls "prod-eu-$ca" \
  --cert tls.crt --key tls.key --dry-run=client -o yaml > "prod-eu-$ca.yaml"
put "prod-eu-$ca.yaml"
```

With a new `cakey-tunnel`, pods lose the API for up to three minutes.
An extension API server that keeps the front proxy's CA in a file of its own needs the new one by hand.

### cakey-etcd

Make a new CA the same way, with `ca=cakey-etcd` in the first line.
The API is down for a minute or two, and no data is lost.

Of three members only `prod-eu-etcd-2` restarts, and the others refuse its certificate.
So once it has restarted, delete their pods, too:

```sh
kubectl -n team-a delete pod prod-eu-etcd-0 prod-eu-etcd-1
```

### cakey-kubeconfig-requests

Lodia makes a new one itself.
Only a [rotation](../guides/rotate-credentials.md#a-leaked-kubeconfig) ends existing kubeconfigs before they expire, unless `prod-eu-client-ca` is lost, too: then they end at once.

### client-ca, together with the kubelet signer

The running API servers publish the certificates that they trust.
These commands keep those of the client CA, and leave out what the cluster's administrators added:

```sh
mkdir client-ca && cd client-ca
kubectl -n team-a get secret prod-eu-lodia-kubeconfig -o jsonpath='{.data.kubeconfig}' | base64 -d > lodia.kubeconfig
kubectl config view --kubeconfig=lodia.kubeconfig --raw \
  -o jsonpath='{.users[0].user.client-certificate-data}' | base64 -d > lodia.crt
kubectl -n team-a port-forward service/prod-eu-kube-apiserver 6443:443 > port-forward.log &
sleep 3
kubectl --kubeconfig=lodia.kubeconfig --server=https://127.0.0.1:6443 -n kube-system \
  get configmap extension-apiserver-authentication -o jsonpath='{.data.client-ca-file}' > trusted.pem
kill $!
awk '/BEGIN CERTIFICATE/{n++} /BEGIN CERTIFICATE/,/END CERTIFICATE/{print > ("cert-" n ".pem")}' trusted.pem
for f in $(find . -name 'cert-*.pem'); do
  openssl verify -untrusted lodia.crt -CAfile "$f" lodia.crt > /dev/null 2>&1 && cat "$f"; done > root.crt
cat root.crt > roots.crt
kubectl -n team-a get secret prod-eu-cakey-client --ignore-not-found \
  -o jsonpath='{.data.replaced\.crt}' | base64 -d >> roots.crt
for f in $(find . -name 'cert-*.pem'); do
  openssl verify -CAfile roots.crt "$f" > /dev/null 2>&1 && cat "$f"; done > ca.crt
for key in tls replaced; do
  kubectl -n team-a get secret prod-eu-cakey-kubeconfig-requests -o jsonpath="{.data.$key\.crt}" | base64 -d >> ca.crt; done
grep -c 'BEGIN CERTIFICATE' root.crt ca.crt
```

If either count is 0, stop: mend what the errors say, such as a busy port 6443, and begin again in a new folder.
Only if the cluster's API no longer answers, or Lodia's kubeconfig is gone or refused, [cut every node off](../guides/rotate-credentials.md#when-the-nodes-have-to-join-again) with a new client CA.

With both above 0, put the bundle back:

```sh
kubectl -n team-a create secret generic prod-eu-client-ca --from-file=ca.crt --dry-run=client -o yaml > prod-eu-client-ca.yaml
put prod-eu-client-ca.yaml
```

Lodia then makes a missing kubelet signer itself.
A missing `cakey-client` you rotate now, as above.

## When the operator is down

The tokens of the cluster's components last for six more days, or with a `service-account-max-token-expiration` below seven days for at least half of it.

Nobody answers a `KubeconfigRequest`, so sign yourself what one would give you for a day:

```sh
umask 077
openssl ecparam -name prime256v1 -genkey -noout -out me.key
openssl req -new -key me.key -subj "/O=lodia:cluster-admins/CN=lodia:user:$USER" -out me.csr
openssl x509 -req -sha256 -in me.csr -days 1 -set_serial 0x$(openssl rand -hex 16) -out me.crt \
  -CA <(kubectl -n team-a get secret prod-eu-cakey-kubeconfig-requests -o jsonpath='{.data.tls\.crt}' | base64 -d) \
  -CAkey <(kubectl -n team-a get secret prod-eu-cakey-kubeconfig-requests -o jsonpath='{.data.tls\.key}' | base64 -d)
kubectl -n team-a get secret prod-eu-cakey-kubeconfig-requests -o jsonpath='{.data.links\.crt}' | base64 -d >> me.crt

# an IPv6 address needs brackets in the URL
server=https://$(kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.endpoint.apiServer.host}:{.status.endpoint.apiServer.port}')
config() { kubectl config --kubeconfig me.kubeconfig "$@"; }
config set-cluster prod-eu --server "$server" --embed-certs \
  --certificate-authority <(kubectl -n team-a get secret prod-eu-ca-bundle -o jsonpath='{.data.ca\.crt}' | base64 -d)
config set-credentials me --client-certificate me.crt --client-key me.key --embed-certs
config set-context prod-eu --cluster prod-eu --user me
config use-context prod-eu
```

Only a [rotation](../guides/rotate-credentials.md#a-leaked-kubeconfig) of `KubeconfigRequestCA` ends the certificate sooner.
