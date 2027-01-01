---
description: "Replace what signs the certificates of a hosted Kubernetes cluster's nodes: after a leak, when each has to join again, or without one noticing."
---

# Rotate the kubelet signer

It signs the certificate of every node.
Whoever has it can act in the cluster as anybody.

Rotate it when the Secret `<cluster>-kubelet-signer` has leaked.
If somebody may have used it, [that is not enough](rotate-credentials.md#if-it-may-have-been-used).
After a machine was stolen, [refuse its node alone](rotate-credentials.md#a-stolen-machine).
If the Secret is lost, Lodia makes another by itself, unless [the runbook](../runbooks/ca-key.md#client-ca-together-with-the-kubelet-signer) sent you here.

## When the nodes have to join again

1. Set `spec.health.holdControllerManager: false`.
   Otherwise Lodia takes the cut-off nodes for [a broken link](../concepts/silent-nodes.md) and stops the controller manager, without which none can join.
2. Delete the join tokens of the cluster, or a node that still has one gets a new certificate by itself.
3. Create this, which cuts every node off within minutes:

    ```yaml
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata:
      name: prod-eu-kubelet-signer-2026-12
      namespace: team-a
    spec:
      controlPlaneRef: {name: prod-eu}
      credential: KubeletSigner
      requestedBy: alice
      gracePeriodSeconds: 0
    ```

    If the runbook sent you here, add `ifLost: Replace`.

4. Once it is `Completed`, delete the open requests, which may be of a cut-off node.
   Use a [kubeconfig](access.md) that has `ClusterAdmin`:

    ```sh
    kubectl --kubeconfig prod-eu.kubeconfig delete csr --field-selector spec.signerName=kubernetes.io/kube-apiserver-client-kubelet
    ```

5. Run `kubeadm reset` on each node and [join it](join-nodes.md) with a new token.
   Leave the approval of [kubelet certificates](../operate/kubelet-certificates.md) on: a joining node needs it.
6. Set `holdControllerManager` back, and [copy the CA keys](../operate/ca-keys.md) again.

To have the nodes join one at a time, name the time that you need in step 3, such as `604800` for a week, and skip step 4.
Join them from `Prepared` on: at `status.graceEndTime` every other node is cut off.
Until then a leaked certificate works, and can be renewed.

### Which nodes still have the old certificate

On a node, as root, this names what signed its certificate:

```sh
openssl x509 -noout -issuer -in /var/lib/kubelet/pki/kubelet-client-current.pem
```

Once the object is `Prepared`, this is the new signer:

```sh
kubectl -n team-a get secret prod-eu-kubelet-signer -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -subject
```

Join each node that names another.
Once none is left, lower `gracePeriodSeconds` to 1, which ends the old one at once.

## If nothing has leaked

Create the object without `gracePeriodSeconds`, and do nothing else.
Within 30 days each node renews its certificate by itself, and none notices.
