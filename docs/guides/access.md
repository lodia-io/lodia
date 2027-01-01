---
description: "Get a kubeconfig for a hosted cluster: short-lived ones for people through KubeconfigRequest, and a token for each component."
---

# Give people and components access

## A kubeconfig for an hour

A person asks for one with a `KubeconfigRequest`, and their private key never leaves their machine.
For the cluster `prod-eu` in the namespace `team-a`:

```sh
cluster=prod-eu
umask 077
openssl ecparam -name prime256v1 -genkey -noout -out $cluster.key
openssl req -new -key $cluster.key -subj /CN=$cluster -out $cluster.csr
user=$(kubectl auth whoami -o jsonpath='{.status.userInfo.username}')
request=$(kubectl create -n team-a -o name -f - <<EOF
apiVersion: lodia.io/v1alpha1
kind: KubeconfigRequest
metadata: {generateName: $cluster-}
spec:
  controlPlaneRef: {name: $cluster}
  username: "$user"
  access: ClusterAdmin
  expirationSeconds: 3600
  request: $(base64 < $cluster.csr | tr -d '\n')
EOF
)
kubectl wait -n team-a "$request" --for=condition=Ready --timeout=1m
kubectl get -n team-a "$request" -o jsonpath='{.status.kubeconfig}' | base64 -d > $cluster.kubeconfig
name=$(kubectl config view --kubeconfig=$cluster.kubeconfig -o jsonpath='{.users[0].name}')
kubectl config set-credentials "$name" --client-key=$cluster.key --embed-certs --kubeconfig=$cluster.kubeconfig
kubectl get nodes --kubeconfig=$cluster.kubeconfig
```

If nobody answers the request because Lodia is down, [sign a kubeconfig yourself](../runbooks/ca-key.md#when-the-operator-is-down).

This asks for `ClusterAdmin`, which is not the default.
Set `access` to the level you need:

| `access` | What it allows |
|---|---|
| `ClusterAdmin` | everything |
| `View` | reading, but no Secrets and no custom resources |
| left out, the default | only what the cluster's own RBAC gives the user `lodia:user:<username>` |

`expirationSeconds` is the lifetime, from 10 minutes to 24 hours.
After it the API server answers no request, but a watch or an exec that began before goes on.
Deleting the request does not end the access sooner: only a [rotation](rotate-credentials.md#a-leaked-kubeconfig) with `gracePeriodSeconds: 0` does, for every such kubeconfig of the cluster.
They then get `Unauthorized`, though their requests go on saying `Ready`: make a new request.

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

## For a component

A component hosted beside the cluster, such as Cluster API, a cloud controller or a CSI controller, gets a ServiceAccount of its own in the cluster.
Name the cluster, a dot and the component:

```yaml
apiVersion: lodia.io/v1alpha1
kind: ComponentCredential
metadata:
  name: prod-eu.ccm
  namespace: team-a
spec:
  access: ClusterAdmin
```

Lodia makes `kube-system/lodia-ccm` in the cluster, bound to `cluster-admin` by `access: ClusterAdmin`.
Without `access` it binds nothing, and the cluster's own RBAC decides.
The Secret `prod-eu.ccm.kubeconfig` holds a token for seven days, or less if the cluster allows less, which Lodia replaces each day or sooner:

| Key | For |
|---|---|
| `kubeconfig` | a pod in `team-a` that mounts the whole Secret, since it names the files `token` and `ca.crt` beside it; the pod reads each new token by itself |
| `value` | a reader through the API: read it again on a 401 |

Make the credential with the cluster or later: its token comes once the cluster's `AccessReady` is True.
Until then, a pod that mounts the Secret stays in `ContainerCreating`.
A [restored cluster](replace.md) gets none until you release it and the old one is gone.
To see that the token is there:

```sh
kubectl -n team-a wait componentcredential/prod-eu.ccm --for=condition=Ready --timeout=10m
```

Deleting the credential deletes the ServiceAccount, and its token is refused within ten seconds, though a watch it opened goes on.
If the token leaked, delete the credential and make it again.
What a leaked `ClusterAdmin` token did [stays](rotate-credentials.md#if-it-may-have-been-used).

Whoever may write a `ComponentCredential` and `get` its Secret is `cluster-admin` of the cluster.
Grant `get` by name, and never on all Secrets of the namespace: others hold the [credentials of the bucket](../concepts/security.md).

Give the pod what Lodia gives its own: Pod Security `restricted`, `automountServiceAccountToken: false` unless it needs the management cluster's API, and a NetworkPolicy like [the example's](../examples/componentcredential.yaml).
It lets the pod reach the API server, its cloud's API and any address at port 53, and nothing else.
Mount the component's own Secret, never Cluster API's `<cluster>-kubeconfig`.
A component outside the management cluster signs in with [OIDC](oidc.md) instead, since the Service's address does not reach it.

## Inside the cluster

Get a token for a ServiceAccount with `kubectl create token`.
A Secret of type `kubernetes.io/service-account-token` stays empty.
