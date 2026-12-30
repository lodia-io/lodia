---
description: "Replace the key that signs the ServiceAccount tokens of a hosted Kubernetes cluster after it leaked, while its pods keep the API."
---

# Rotate the ServiceAccount key

This key signs the token of every pod.
Whoever has it can call the cluster's API as any ServiceAccount, until you rotate it.

Rotate it when the Secret `<cluster>-sa-keys`, or a copy of it, has leaked.
If it is lost, start with [the runbook](../runbooks/ca-key.md#encryption-config-and-sa-keys).

## After a leak

Until the old key leaves, the thief gets in.
If it leaves at once, so do the pods: each is refused until its kubelet renews its token, which takes up to an hour.
So bring the pods new tokens first, which takes some 20 minutes:

1. Create this:

    ```yaml
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata:
      name: prod-eu-serviceaccount-key-2026-12
      namespace: team-a
    spec:
      controlPlaneRef: {name: prod-eu}
      credential: ServiceAccountKey
      requestedBy: alice
      gracePeriodSeconds: 3600
    ```

2. Wait until the new key signs, and two minutes more:

    ```sh
    kubectl -n team-a wait credentialrotation/prod-eu-serviceaccount-key-2026-12 --timeout=2h \
      --for=jsonpath='{.status.graceEndTime}' && sleep 120
    ```

    That is five minutes, or 65 if a cloud [checks the tokens](workload-identity.md).

3. Restart the kubelet on every node, with `systemctl restart kubelet`.
   No pod stops, and each gets a new token.
4. Restart the pods whose program reads its token only when it starts.
5. Ten minutes after the kubelets, end the grace:

    ```sh
    kubectl -n team-a patch credentialrotation/prod-eu-serviceaccount-key-2026-12 \
      --type merge -p '{"spec":{"gracePeriodSeconds":0}}'
    kubectl -n team-a wait credentialrotation/prod-eu-serviceaccount-key-2026-12 --for=condition=Ready --timeout=1h
    ```

Then ask again for each token that you hold by hand, as from `kubectl create token`.
Those of a [`ComponentCredential`](access.md#for-a-component) are replaced by themselves.

If you cannot reach the nodes, let the hour pass.
It is enough for every pod but those whose token is made for more than an hour, as for AWS: restart them within it.

To lock the thief out at once and the pods with him, create the object with `gracePeriodSeconds: 0`.
Until the kubelets have renewed the tokens or are restarted, there are no logs, `exec`, webhooks or extension API servers either.

## If nothing has leaked

Leave `gracePeriodSeconds` out.
Tokens of the old key then work for 25 hours, within which every kubelet has renewed those of its pods.
If somebody holds a longer one by hand, name up to 30 days, `2592000`.

## Outside the cluster

A cloud or a Vault that checks the tokens may keep the old key in memory, and accepts it until it reads the keys again.
Lodia publishes the new one for an hour before it signs.
If you serve the documents of the issuer yourself, [change them](workload-identity.md#if-you-serve-the-documents-yourself) when the object says so.

## Afterwards

[Copy the keys](../operate/ca-keys.md) again.
An old copy that is put back brings the old key back, and you have to rotate it again.
