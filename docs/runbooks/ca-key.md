---
description: "Runbook: the CA key of a hosted Kubernetes cluster is missing or unreadable, or Lodia is down and you need a kubeconfig."
---

# A CA key is lost

`CertificatesReady` says `KeyMissing`, and its message names the Secret.

The cluster goes on working, but nothing that the lost CA signs is renewed, and no change of `spec` reaches its API server, controller manager or scheduler.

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

These take a Secret from a file of its name and make it this cluster's again, in place of one that is there:

```sh
umask 077
uid=$(kubectl -n team-a get controlplane prod-eu -o jsonpath='{.metadata.uid}')
put() {
  name=$(basename "$1" .yaml) verb=create
  kubectl -n team-a get secret "$name" > /dev/null 2>&1 && verb=replace
  owner='{"metadata":{"name":"'"$name"'","uid":null,"resourceVersion":null,
    "creationTimestamp":null,"managedFields":null,"finalizers":null,
    "deletionTimestamp":null,"deletionGracePeriodSeconds":null,
    "annotations":{"kubectl.kubernetes.io/last-applied-configuration":null},
    "labels":{"lodia.io/control-plane":"prod-eu"},
    "ownerReferences":[{"apiVersion":"lodia.io/v1alpha1","kind":"ControlPlane",
      "name":"prod-eu","uid":"'"$uid"'","controller":true}]},"immutable":null}'
  kubectl patch --local -f "$1" --type merge -p "$owner" -o yaml | kubectl -n team-a "$verb" -f -
}
```

With [your copies](../operate/ca-keys.md), this is all:

```sh
put "$uid/prod-eu-sa-keys.yaml"
put "$uid/prod-eu-cakey-cluster.yaml"
```

Put back only what is missing: first [`encryption-config`](encryption-key.md), then `sa-keys`, then the CA keys, then `kubelet-signer`.

`CertificatesReady` is true again within a minute, or says what a new `kubelet-signer` waits for.
End a pause with `spec.paused: false`: until then API servers and controller managers that restart wait beside older copies.
Then [copy the keys](../operate/ca-keys.md) again.

## Without a copy

Lodia makes a new CA or ServiceAccount key in place of a lost one only for a [`CredentialRotation`](../guides/rotate-credentials.md) with `ifLost: Replace` in its `spec`.
Nothing takes that back: first do what your Secret's section says before the rotation.
Then create the object, or have one that waits say so:

```sh
kubectl -n team-a patch credentialrotation/prod-eu-cluster-ca-2026-12 --type merge -p '{"spec":{"ifLost":"Replace"}}'
```

One whose grace has begun does not count: create another.

These steps leave the cluster's keys in the current folder: delete them afterwards, but not `$uid`.

### encryption-config and sa-keys

A running API server pod has both, and what two sections below need.
Read them through a debug container, with this in `read.json`:

```json
{"securityContext": {"runAsUser": 65532}, "volumeMounts": [
  {"name": "encryption", "mountPath": "/keys/encryption", "readOnly": true},
  {"name": "sa-keys", "mountPath": "/keys/sa-keys", "readOnly": true},
  {"name": "client-ca", "mountPath": "/keys/client-ca", "readOnly": true},
  {"name": "serving", "mountPath": "/keys/serving", "readOnly": true}]}
```

```sh
pod=$(kubectl -n team-a get pods -o name --field-selector=status.phase=Running \
  -l lodia.io/control-plane=prod-eu,app.kubernetes.io/name=kube-apiserver | head -1)
kubectl -n team-a debug "$pod" -c read --image=busybox:1.37 --profile=restricted --custom=read.json -- sleep 600
kubectl -n team-a wait "$pod" --timeout=2m \
  --for=jsonpath='{.status.ephemeralContainerStatuses[?(@.name=="read")].state.running}' &&
kubectl -n team-a exec "$pod" -c read -- sh -c 'cd /keys && tar -chf - */*' > keys.tar && tar -xf keys.tar
```

To start the container again, give it another name than `read` in every line, or the command does nothing.

For a pod of `kube-controller-manager`, name that in the first line, and mount one volume alone in `read.json`: `client-ca` or `ca-bundle`.

Make both Secrets:

```sh
kubectl -n team-a create secret generic prod-eu-encryption-config \
  --from-file=encryption --dry-run=client -o yaml > prod-eu-encryption-config.yaml &&
kubectl -n team-a create secret generic prod-eu-sa-keys \
  --from-file=sa-keys --dry-run=client -o yaml > prod-eu-sa-keys.yaml
```

Look into both files, then `put` them back.
An empty one would reach the running pods and replace the last copy.
Each can hold more than one file: put back all of them, or a rotation under way cuts pods off.

If no pod runs and there is no copy of `sa-keys`, create a `CredentialRotation` with [`credential: ServiceAccountKey`](../guides/rotate-serviceaccount-key.md) and `ifLost: Replace`.
It makes a new key at once, and every ServiceAccount token stops working.
So restart the kubelets, and then [the pods of step 4](../guides/rotate-serviceaccount-key.md#after-a-leak).
Otherwise pods get new ones within an hour, those made for longer within a day.
Lodia replaces those of [components](../guides/access.md#for-a-component), and others must be asked for again.

### cakey-client

[Rotate it](../guides/rotate-client-ca.md) with `ifLost: Replace`.
The nodes stay.

### cakey-cluster

If the management cluster was lost, make no new CA: restore [its etcd](../operate/ca-keys.md#the-management-cluster-itself).

A rotation replaces the CA, and gives you up to 30 days to replace every node and kubeconfig.
If `CertificatesReady` says that it cuts them off at once, first read what the message names [from a running pod](#encryption-config-and-sa-keys).
For `prod-eu-ca-bundle` that is one of `kube-controller-manager`.
Put it back:

```sh
# prod-eu-apiserver-serving, of the type kubernetes.io/tls
kubectl -n team-a create secret tls prod-eu-apiserver-serving \
  --cert serving/tls.crt --key serving/tls.key --dry-run=client -o yaml > prod-eu-apiserver-serving.yaml
put prod-eu-apiserver-serving.yaml

# prod-eu-ca-bundle
kubectl -n team-a create secret generic prod-eu-ca-bundle \
  --from-file=ca-bundle --dry-run=client -o yaml > prod-eu-ca-bundle.yaml
put prod-eu-ca-bundle.yaml
```

Then [rotate the CA](../guides/rotate-cluster-ca.md#when-the-key-is-lost).

### cakey-etcd and cakey-front-proxy

Rotate [etcd's CA](../guides/rotate-etcd-ca.md) or [the front proxy's](../guides/rotate-front-proxy-ca.md) with `ifLost: Replace`.
No data is lost, and the nodes stay.

If certificates of etcd are gone as well, three members may then [refuse each other](../operate/troubleshooting.md#etcds-members-refuse-each-other) until you delete them.

### cakey-kubeconfig-requests

Lodia makes a new one itself.
Only a [rotation](../guides/rotate-credentials.md#a-leaked-kubeconfig) ends existing kubeconfigs before they expire, unless `prod-eu-client-ca` is lost, too: then they end at once.

### client-ca, together with the kubelet signer

One that is lost alone costs nothing: Lodia writes `client-ca` again from the keys, or makes a new signer.
If both are, your copy of `kubelet-signer` brings both back.

Without one, read `client-ca` [from a running pod](#encryption-config-and-sa-keys) of `kube-apiserver` or `kube-controller-manager`.
Put it back, and no node notices:

```sh
kubectl -n team-a create secret generic prod-eu-client-ca \
  --from-file=client-ca --dry-run=client -o yaml > prod-eu-client-ca.yaml
put prod-eu-client-ca.yaml
```

Lodia then makes a missing kubelet signer itself.
A missing `cakey-client` you rotate now, as above.

Only if none of these pods runs, [every node has to join again](../guides/rotate-kubelet-signer.md#when-the-nodes-have-to-join-again).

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
