---
description: "End a leaked kubeconfig of a hosted Kubernetes cluster, or replace its client CA before it expires, and what its nodes notice."
---

# Rotate credentials

Lodia renews certificates by itself, and no node notices.
About every eight months that restarts etcd, whatever the maintenance window says.
Where konnectivity is older than v0.37.3, as on Kubernetes 1.35 and 1.36, the API server restarts, too.
With a single etcd the API is then gone for about 20 seconds.

Rotate when something has leaked, or before a CA expires.

| What leaked | `credential` | What happens |
|---|---|---|
| The kubeconfig of Lodia or of a control plane component | `ClientCA` | every copy stops working, the nodes keep working |
| A kubeconfig from a `KubeconfigRequest` | `KubeconfigRequestCA` | every such kubeconfig of the cluster stops working |
| The Secret `<cluster>-kubelet-signer`, or a node's certificate | `ClientCA` with `Revoke` | every node has to [join again](#when-the-nodes-have-to-join-again) |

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
```

This is for a kubeconfig from a `KubeconfigRequest`; for that of Lodia or of a control plane component, set `credential: ClientCA`.
`requestedBy` is your own name in the management cluster, the one that `kubectl auth whoami` prints.
You need the right to `create` on `controlplanes/credentialrotation`, and to `update` it if you want to shorten the grace period.

Wait for the end:

```sh
kubectl -n team-a wait credentialrotation/prod-eu-leak-2026-12 --for=condition=Ready --timeout=1h
```

The request CA takes a few minutes, the client CA about half an hour.
Only then does the leaked kubeconfig stop working.

Nothing stops a rotation that has started, not even deleting the object.

Nothing else ends such a kubeconfig before it expires.
If you delete its ClusterRoleBinding in the cluster or its Secret, Lodia puts it back.

## Once a year, without haste

A rotation with `credential: ClientCA` replaces the client CA, and no node notices.
Each gets a certificate of the new CA by itself within 30 days.

To end the old certificates at a set date instead, revoke them, here after a week:

```yaml
spec:
  credential: ClientCA
  kubeletCertificates: Revoke
  gracePeriodSeconds: 604800
```

First set `spec.health.holdControllerManager: false`, and set it back once the nodes have joined.
Otherwise, if most nodes have not joined by the end, Lodia stops the controller manager, and then none can join.
Leave the approval of kubelet certificates on: a joining node needs it.

Once the rotation is `Prepared`, both CAs are trusted until the week is over, so the nodes can [join again](join-nodes.md) one at a time.
One that still shows an old certificate by then is cut off.
You can only lower the period later.

## When the nodes have to join again

If the kubelet signer or a node's certificate leaked, the certificates of every node must go, too.
If nothing leaked, skip steps 2 and 3, and with a grace period join the nodes [during it](#once-a-year-without-haste):

1. Set `spec.health.holdControllerManager: false`.
   Otherwise Lodia takes the cut-off nodes for [a broken link](../concepts/silent-nodes.md).
2. Turn the automatic approval off, as in [Approve kubelet certificates](../operate/kubelet-certificates.md), or stop your own approver.
   While both CAs are trusted, a node with an old certificate would get one of the new signer by itself.
   Check that `kubectl -n team-a get deployment prod-eu-kube-controller-manager -o yaml | grep csrapproving` finds it, then wait for `kubectl -n team-a rollout status deployment/prod-eu-kube-controller-manager`.
3. Delete the join tokens of the cluster, or a node that still has one gets a new certificate by itself.
4. Unless a message about a rotation sent you here, create one with `credential: ClientCA` and `kubeletCertificates: Revoke`.
5. Once it is `Completed`, delete the requests that waited meanwhile, or the approval approves them when it comes back.
   Use a [kubeconfig](access.md) that has `ClusterAdmin`:

    ```sh
    kubectl --kubeconfig prod-eu.kubeconfig delete csr --field-selector spec.signerName=kubernetes.io/kube-apiserver-client-kubelet
    ```

    If a machine was stolen, delete its Node now: until its pods are gone, their tokens work, for up to a year.

    Then turn the approval back on, run `kubeadm reset` on each cut-off node and [join it](join-nodes.md) with a new token.

6. Set `holdControllerManager` back.

## Afterwards

[Copy the CA keys](../operate/ca-keys.md) again.

Meanwhile, leave the Secret `<cluster>-cakey-client-next` alone: without it the nodes are cut off.

## What cannot be rotated yet

The cluster CA, the CAs of etcd, the front proxy and the tunnel, the ServiceAccount key and the encryption key.
Nor can the certificates that these CAs signed, such as `<cluster>-apiserver-etcd-client`.
A leaked one works until it expires, at most a year, or until you [put in a new CA by hand](../runbooks/ca-key.md#without-a-copy).
The cluster CA lives for ten years and the others for five, and the alert [`LodiaCAExpiring`](../operate/alerts.md#lodiacaexpiring) warns a year ahead.
