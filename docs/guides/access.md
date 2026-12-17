---
description: "Get a kubeconfig for a hosted cluster: short-lived ones for people through KubeconfigRequest, and the admin one for automation."
---

# Give people access

## A kubeconfig for an hour

A person asks for one with a `KubeconfigRequest`, and their private key never leaves their machine.
For the cluster `prod-eu` in the namespace `team-a`:

```sh
umask 077
openssl ecparam -name prime256v1 -genkey -noout -out prod-eu.key
openssl req -new -key prod-eu.key -subj /CN=prod-eu -out prod-eu.csr
user=$(kubectl auth whoami -o jsonpath='{.status.userInfo.username}')
request=$(kubectl create -n team-a -o name -f - <<EOF
apiVersion: lodia.io/v1alpha1
kind: KubeconfigRequest
metadata: {generateName: prod-eu-}
spec:
  controlPlaneRef: {name: prod-eu}
  username: "$user"
  access: ClusterAdmin
  request: $(base64 < prod-eu.csr | tr -d '\n')
EOF
)
kubectl wait -n team-a "$request" --for=condition=Ready --timeout=1m
kubectl get -n team-a "$request" -o jsonpath='{.status.kubeconfig}' | base64 -d > prod-eu.kubeconfig
name=$(kubectl config view --kubeconfig=prod-eu.kubeconfig -o jsonpath='{.users[0].name}')
kubectl config set-credentials "$name" --client-key=prod-eu.key --embed-certs --kubeconfig=prod-eu.kubeconfig
kubectl get nodes --kubeconfig=prod-eu.kubeconfig
```

This asks for `ClusterAdmin`, which is not the default.
Set `access` to the level you need:

| `access` | What it allows |
|---|---|
| `ClusterAdmin` | everything |
| `View` | reading, but no Secrets and no custom resources |
| left out, the default | only what the cluster's own RBAC gives the user `lodia:user:<username>` |

`expirationSeconds` sets another lifetime, from 10 minutes to 24 hours.
Deleting the request does not end the access sooner: only a [rotation](rotate-credentials.md#a-leaked-kubeconfig) does, for every such kubeconfig of the cluster.

## Who may ask

The RBAC of the management cluster decides.
This Role lets its holders ask for `View` of `prod-eu`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: prod-eu-viewers
  namespace: team-a
rules:
- apiGroups: [lodia.io]
  resources: [kubeconfigrequests]
  verbs: [create, get, list, watch]
- apiGroups: [lodia.io]
  resources: [controlplanes/viewerkubeconfig]
  resourceNames: [prod-eu]
  verbs: [create]
```

For `ClusterAdmin` the resource is `controlplanes/adminkubeconfig`.
Neither includes the other.

The first rule alone lets its holders ask without `access`, in their own name, for every cluster in the namespace.

## From a platform's backend

A backend may ask in the name of its users: grant it `create` on `controlplanes/userkubeconfig` beside the level.
It can then act as any user of that cluster, so name the cluster in `resourceNames` and grant it to that backend alone.
The kubeconfig comes without a key, and the user adds theirs, so the backend never sees it.

## For automation

The Secret `<cluster>-admin-kubeconfig` holds a kubeconfig with full access, under the key `kubeconfig`.
Lodia renews it, so read it again on every run.

Grant `get` on that Secret by name, and never on all Secrets of the namespace: others hold the [credentials of the bucket](../concepts/security.md).

Inside a cluster, get a token for a ServiceAccount with `kubectl create token`.
A Secret of type `kubernetes.io/service-account-token` stays empty.
