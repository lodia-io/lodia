---
description: "End a leaked kubeconfig of a hosted Kubernetes cluster, or replace a client CA whose key is lost, and what the nodes notice."
---

# Rotate credentials

Lodia renews certificates by itself, and no node notices.
About every eight months that restarts etcd, whatever the maintenance window says.
With konnectivity before v0.37.3, as on Kubernetes 1.35 and 1.36, the API server restarts, too.
A single etcd takes the API with it for 20 seconds.

Rotate when something has leaked, or when the key of a CA [is lost](../runbooks/ca-key.md).
Age is no reason: a CA that Lodia does not renew lives for thirty years.

| What leaked | `credential` | What happens |
|---|---|---|
| The kubeconfig of Lodia or of a control plane component | `ClientCA` | every copy stops working, the nodes keep working |
| A kubeconfig from a `KubeconfigRequest` | `KubeconfigRequestCA` | every such kubeconfig of the cluster stops working |
| The Secret `<cluster>-cakey-cluster`, or a certificate of that CA, such as `<cluster>-apiserver-serving` | `ClusterCA` | you [replace the nodes](rotate-cluster-ca.md) |
| The Secret `<cluster>-cakey-etcd`, `-cakey-front-proxy` or `-cakey-tunnel`, or a certificate of theirs, such as `<cluster>-apiserver-etcd-client` | `InternalCAs` | [no node notices](rotate-internal-cas.md) |
| The Secret `<cluster>-kubelet-signer`, or a node's certificate | `KubeletSigner`, and behind a Gateway `InternalCAs` after its end | every node has to [join again](#when-the-nodes-have-to-join-again) |
| The Secret `<cluster>-sa-keys` | `ServiceAccountKey` | pods [need new tokens](rotate-serviceaccount-key.md) |
| The Secret `<cluster>-encryption-config` | `EncryptionKey` | [another key](rotate-encryption-key.md) writes |

The token of a component beside the cluster ends when you delete its `ComponentCredential`.
[Its guide](access.md#for-a-component) also says what to do after a `ClusterAdmin` one leaked.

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

Without the 0, the kubeconfig works on for up to a day.
For one of Lodia or of a control plane component, set `credential: ClientCA` and leave `gracePeriodSeconds` out.

`requestedBy` is your name in the management cluster, as `kubectl auth whoami` prints it.
You need `create` on `controlplanes/credentialrotation`, and `update` to change its `spec` later.

Wait for the end:

```sh
kubectl -n team-a wait credentialrotation/prod-eu-leak-2026-12 --for=condition=Ready --timeout=1h
```

The request CA takes a few minutes, the client CA about half an hour.
Only then does the leaked kubeconfig stop working.

Deleting the object stops no rotation that has started.
If something leaks in the middle, create another: it starts by itself after the first, whose grace it can shorten.

Nothing else ends such a kubeconfig before it expires.
If you delete its ClusterRoleBinding in the cluster or its Secret, Lodia puts it back.

## When the nodes have to join again

`credential: KubeletSigner` replaces what signs the certificate of every node.

If nothing has leaked, leave `gracePeriodSeconds` out: within 30 days each node renews its certificate by itself, and none notices.
After a leak every node has to join again:

1. Set `spec.health.holdControllerManager: false`.
   Otherwise Lodia takes the cut-off nodes for [a broken link](../concepts/silent-nodes.md) and stops the controller manager, without which none can join.
2. Delete the join tokens of the cluster, or a node that still has one gets a new certificate by itself.
3. Create the rotation with `gracePeriodSeconds: 0`, which cuts every node off within minutes.
   If [the runbook](../runbooks/ca-key.md) sent you here, add `ifLost: Replace`.
4. Once it is `Completed`, delete the open requests, which may be of a cut-off node.
   Use a [kubeconfig](access.md) that has `ClusterAdmin`:

    ```sh
    kubectl --kubeconfig prod-eu.kubeconfig delete csr --field-selector spec.signerName=kubernetes.io/kube-apiserver-client-kubelet
    ```

    If a machine was stolen, delete its Node now: until its pods are gone, their tokens work, for up to a year.
    Behind a Gateway it had a certificate of the tunnel's, too, which [`InternalCAs`](rotate-internal-cas.md) ends.

5. Run `kubeadm reset` on each node and [join it](join-nodes.md) with a new token.
   Leave the approval of [kubelet certificates](../operate/kubelet-certificates.md) on: a joining node needs it.
6. Set `holdControllerManager` back.

To have the nodes join one at a time, name the time that you need in step 3, such as `604800` for a week, and skip step 4.
Join them from `Prepared` on: at `status.graceEndTime` every other node is cut off.
Until then a leaked certificate works, and can be renewed.

## Afterwards

[Copy the CA keys](../operate/ca-keys.md) again.
