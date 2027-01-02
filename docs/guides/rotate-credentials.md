---
description: "What to rotate after a leak, a theft or a break-in in a hosted Kubernetes cluster, and what to do when a rotation does not end."
---

# Rotate credentials

Lodia renews certificates by itself.
Rotate when something has leaked, and otherwise [once a year](rotate-yearly.md).
If a key is lost, start with [the runbook](../runbooks/ca-key.md).

| What leaked | `credential` | What happens |
|---|---|---|
| `<cluster>-cakey-kubeconfig-requests`, whose holder can act as anybody, or a kubeconfig from a `KubeconfigRequest` | `KubeconfigRequestCA` | every such kubeconfig of the cluster [stops working](#a-leaked-kubeconfig) |
| The kubeconfig of Lodia or of a control plane component, or `<cluster>-cakey-client` | `ClientCA` | every copy [stops working](rotate-client-ca.md), and no node notices |
| A machine, or the certificate of its node | none | [that node alone](#a-stolen-machine) is refused |
| `<cluster>-kubelet-signer` | `KubeletSigner` | every node has to [join again](rotate-kubelet-signer.md) |
| `<cluster>-cakey-cluster`, or a certificate of that CA, such as `<cluster>-apiserver-serving` | `ClusterCA` | you [replace the nodes](rotate-cluster-ca.md) |
| `<cluster>-cakey-etcd`, or a certificate of that CA, such as `<cluster>-apiserver-etcd-client` | `EtcdCA` | [a single etcd restarts](rotate-etcd-ca.md) |
| `<cluster>-cakey-front-proxy` or `<cluster>-front-proxy-client` | `FrontProxyCA` | [extension API servers](rotate-front-proxy-ca.md) may notice |
| `<cluster>-sa-keys` | `ServiceAccountKey` | pods [need new tokens](rotate-serviceaccount-key.md) |
| `<cluster>-encryption-config` | `EncryptionKey` | [another key](rotate-encryption-key.md) writes |
| The token of a component beside the cluster | none | you [make its credential again](access.md#for-a-component) |
| The credentials of the bucket | none | you [change them](../install/backups.md#change-the-credentials) |
| All of it, as with a [copy of the keys](../operate/ca-keys.md) | all eight | every node [joins again](#everything-leaked) |

## If it may have been used

**No rotation undoes what a thief did** who could change the cluster or read its Secrets.
Whatever they made stays, and so does each token that they asked for: it works for up to a year, and no object shows it.
They can also get another credential just before theirs ends, so no rotation locks them out.

Rotate, and then:

- [Replace the cluster](replace.md) from a `Backup` taken before the leak.
  Without one, make a new cluster, with workloads from source, not from the old one.
- Replace the passwords in its Secrets, which the `Backup` brings back, and after a leak from its namespace [the credentials of the bucket](../install/backups.md#change-the-credentials), too.

After a leaked kubeconfig with `View` a rotation is enough, since that reads no Secret and changes nothing.

## A leaked kubeconfig

```yaml
apiVersion: lodia.io/v1alpha1
kind: CredentialRotation
metadata:
  name: prod-eu-leak-2026-12
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
  credential: KubeconfigRequestCA
  requestedBy: alice
  gracePeriodSeconds: 0
```

Without the 0, it works on for up to a day.

`requestedBy` is your name in the management cluster, as `kubectl auth whoami` prints it, or [that of your Git tool](rotate-yearly.md#from-git-and-for-many-clusters).
You need `create` on `controlplanes/credentialrotation`, and `update` to change it later.

It takes a few minutes:

```sh
kubectl -n team-a wait credentialrotation/prod-eu-leak-2026-12 --for=condition=Ready --timeout=1h
```

Only then does the kubeconfig stop working: deleting its `KubeconfigRequest` ends nothing, and Lodia puts its ClusterRoleBindings back.

Deleting the object stops no rotation that has started, but [no alert](../operate/alerts.md#lodiarotationcutsnodesoff) speaks of it then.
If something leaks in the middle, create another with the same 0: it ends the grace of the first, and then starts by itself.

## A stolen machine

It holds the certificate of its node, and whatever its pods could read.
The other nodes stay as they are:

1. [Remove the node](../operate/kubelet-certificates.md#remove-a-node): refuse it with the policy there, then delete its Node, and the join tokens that the machine may hold.
2. Replace the passwords in the Secrets that its pods used.
3. If the ServiceAccount of one of them could change the cluster, see [the section above](#if-it-may-have-been-used).

## Everything leaked

Whoever can read the Secrets of a cluster's namespace has them all.
If they may have used one, [replace the cluster](#if-it-may-have-been-used).
Otherwise first close their way in, or they read the new ones, too.

1. Set `spec.health.holdControllerManager: false` and delete the join tokens, as in steps 1 and 2 [for the kubelet signer](rotate-kubelet-signer.md#when-the-nodes-have-to-join-again).
2. Create these, which cut every node, pod and person off within minutes:

    ```yaml
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-cluster-ca, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: ClusterCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-kubelet-signer, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: KubeletSigner, gracePeriodSeconds: 0}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-client-ca, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: ClientCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-etcd-ca, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: EtcdCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-front-proxy-ca, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: FrontProxyCA}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-request-ca, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: KubeconfigRequestCA, gracePeriodSeconds: 0}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-serviceaccount-key, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: ServiceAccountKey, gracePeriodSeconds: 0}
    ---
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata: {name: prod-eu-break-in-2026-12-encryption-key, namespace: team-a}
    spec: {controlPlaneRef: {name: prod-eu}, requestedBy: alice, credential: EncryptionKey, gracePeriodSeconds: 0}
    ```

3. Wait for the first two and a quarter of an hour, or a node has to join twice:

    ```sh
    kubectl -n team-a wait credentialrotation/prod-eu-break-in-2026-12-cluster-ca credentialrotation/prod-eu-break-in-2026-12-kubelet-signer \
      --for=condition=Ready --timeout=2h && sleep 900
    ```

4. With a new kubeconfig, have every node join, as in steps 4 to 6 there.
5. [Change the credentials of the bucket](../install/backups.md#change-the-credentials), and replace the passwords in the cluster's Secrets: the old encryption key opens the old snapshots.
6. See that all eight are `Completed`, and do what each message asks:

    ```sh
    kubectl -n team-a get credentialrotations \
      -o custom-columns='NAME:.metadata.name,REASON:.status.conditions[0].reason,MESSAGE:.status.conditions[0].message'
    ```

## If a rotation does not end

```sh
kubectl -n team-a get credentialrotation prod-eu-leak-2026-12 -o jsonpath='{.status.conditions[0].message}{"\n"}'
```

The message says what it waits for.
Where it points to the conditions of the `ControlPlane`, [read those](../operate/troubleshooting.md), the true ones, too.
Each names what does not start, what the cluster refuses, or a pod on [a lost node](../operate/troubleshooting.md#a-node-of-the-management-cluster-is-lost).

## Afterwards

[Copy the CA keys](../operate/ca-keys.md) again.
Keep no `Completed` object, nor its manifest in Git: applied anew, it rotates again.
