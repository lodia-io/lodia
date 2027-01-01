---
description: "Try hosted Kubernetes control planes on one machine: a management cluster on kind, Lodia in it, and a first cluster that answers kubectl."
---

# Run a first cluster on kind

In a few minutes, on one machine with Docker: a management cluster on kind, Lodia in it, and a control plane that answers.
Nothing here is for production; [Install Lodia](install/README.md) says what a real management cluster needs.

You need Docker with about 2 GiB of memory to spare, [kind](https://kind.sigs.k8s.io/) v0.32 or later (Lodia needs Kubernetes 1.36 or newer), `kubectl`, `helm` and `openssl`.
A coding agent can do these steps from one sentence: "Bring up a hosted control plane with Lodia (lodia.io) on kind."

## 1. A management cluster

```sh
kind create cluster --name lodia --kubeconfig lodia.kubeconfig
export KUBECONFIG=$PWD/lodia.kubeconfig
```

The commands below go by `KUBECONFIG`: set it again in a new shell, or they act on the cluster that your own kubeconfig points at.

## 2. Lodia

```sh
helm install lodia oci://ghcr.io/lodia-io/charts/lodia --version 0.1.0-alpha.9 \
  -n lodia-system --create-namespace --wait
```

Then say once how every cluster's etcd is stored, in `class.yaml`:

```yaml
apiVersion: lodia.io/v1alpha1
kind: DatastoreClass
metadata:
  name: default
  annotations:
    lodia.io/is-default-class: "true"
spec:
  storage:
    size: 16Gi
```

```sh
kubectl apply -f class.yaml
```

## 3. A control plane

In `demo.yaml`:

```yaml
apiVersion: lodia.io/v1alpha1
kind: ControlPlane
metadata:
  name: demo
  namespace: demo
spec:
  version: v1.38.0
  endpoint:
    nodePort: {}
  networking:
    serviceCIDRs: [10.96.0.0/16]
    podCIDRs: [10.244.0.0/16]
```

```sh
kubectl create namespace demo
kubectl apply -f demo.yaml
kubectl -n demo wait controlplane/demo --for=condition=Ready --timeout=5m
kubectl -n demo get pods
```

One `ControlPlane` is four pods: a kube-apiserver, a controller manager, a scheduler and an etcd of its own.

## 4. Talk to it

Ask for a kubeconfig that lasts an hour, with a private key that stays on your machine:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out demo.key
openssl req -new -key demo.key -subj /CN=demo -out demo.csr
user=$(kubectl auth whoami -o jsonpath='{.status.userInfo.username}')
request=$(kubectl -n demo create -o name -f - <<EOF
apiVersion: lodia.io/v1alpha1
kind: KubeconfigRequest
metadata: {generateName: demo-}
spec:
  controlPlaneRef: {name: demo}
  username: "$user"
  access: ClusterAdmin
  request: $(base64 < demo.csr | tr -d '\n')
EOF
)
kubectl -n demo wait "$request" --for=condition=Ready --timeout=1m
kubectl -n demo get "$request" -o jsonpath='{.status.kubeconfig}' | base64 -d > demo.kubeconfig
kubectl config set-credentials "lodia:user:$user" --client-key=demo.key --embed-certs --kubeconfig=demo.kubeconfig
```

Then use it:

```sh
docker run --rm --network kind -v "$PWD:/w" registry.k8s.io/kubectl:v1.38.0 \
  --kubeconfig /w/demo.kubeconfig get namespaces
```

`kubectl` runs in a container here because the endpoint is an address on Docker's network `kind`, which a Mac or Windows host does not reach.
The cluster has no nodes yet, so its CoreDNS pods wait in `Pending` until [nodes join](guides/join-nodes.md).

## 5. Clean up

```sh
kind delete cluster --name lodia --kubeconfig lodia.kubeconfig
```

## Next

- [Install Lodia](install/README.md) on a real management cluster.
- [Create a cluster](guides/create.md), [join nodes](guides/join-nodes.md) and [get a kubeconfig](guides/access.md).
- Start from one of the [examples](examples/README.md).
- With Cluster API, [try Lodia's provider on kind](https://github.com/lodia-io/cluster-api-provider-lodia/blob/main/docs/try-on-kind.md): a cluster with a worker.
