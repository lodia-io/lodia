---
description: "Rotate the key that encrypts the Secrets of a hosted Kubernetes cluster in etcd, or change its provider to secretbox, aescbc or identity."
---

# Rotate the encryption key

This key encrypts the cluster's Secrets in etcd, in its snapshots and in each `Backup`.
It lies in the management cluster, in the Secret `<cluster>-encryption-config`.

Rotate it when that Secret or a copy of it has leaked, or when a policy of yours asks for a new key.
If it is lost, see [the runbook](../runbooks/encryption-key.md).

No node or pod notices, and no API server restarts.

## Make a new key

1. Create this:

    ```yaml
    apiVersion: lodia.io/v1alpha1
    kind: CredentialRotation
    metadata:
      name: prod-eu-encryption-key-2026-12
      namespace: team-a
    spec:
      controlPlaneRef: {name: prod-eu}
      credential: EncryptionKey
      requestedBy: alice
    ```

    The new key encrypts nothing for 25 hours, so that your daily copy has it before anything depends on it.
    They begin anew after `CertificatesReady` was False for more than a minute, since nothing is copied then.
    If you copy less often, set a longer `gracePeriodSeconds`.
    After a leak, add `gracePeriodSeconds: 0`: then it writes after about seven minutes.

2. As soon as the new key is there, [copy the keys](../operate/ca-keys.md):

    ```sh
    kubectl -n team-a wait credentialrotation/prod-eu-encryption-key-2026-12 --timeout=1h \
      --for=jsonpath='{.status.graceEndTime}'
    ```

    If the management cluster is lost before that copy, so is what the new key wrote.

3. Wait until every Secret in etcd is written again with the new key:

    ```sh
    kubectl -n team-a wait credentialrotation/prod-eu-encryption-key-2026-12 --for=condition=Ready --timeout=27h
    ```

**The old key stays in the file, for reading only.**
So the newest copy of `<cluster>-encryption-config` opens every snapshot of this cluster.

After a leak that is not enough.
Whoever has the old key and an old snapshot can read the Secrets in it, so replace the passwords and tokens that they hold, too.
If one of them let the thief into the cluster, [that is not enough either](rotate-credentials.md#if-it-may-have-been-used).

## Change the provider

`secretbox` is the default, and `aescbc` encrypts, too.
`identity` stores Secrets in plain text, in the bucket as well, and then there is no key to rotate.

```sh
kubectl -n team-a patch controlplane prod-eu --type merge \
  -p '{"spec":{"apiServer":{"encryption":{"provider":"aescbc"}}}}'
```

The new provider writes after 25 hours, and then every Secret is written again.
If you change back before another rotation, the one from before writes at once, since your copies have its key.
If `CertificatesReady` was False for more than a minute meanwhile, it waits as long as the new one did.
`CertificatesReady` says in its message how far that is, until it is done.

For less than 25 hours, create the object above beside the change, with a lower `gracePeriodSeconds`.
Every Secret may then be written once more, with a key of the object's own.

## If it does not end

The object's message names what it waits for.
If it names nothing, see whether `AccessReady` of the `ControlPlane` is True.

- **A Secret that the cluster refuses to write again:** a webhook or a policy there is in the way.
  Mend that, and Lodia goes on within a minute, or within nine where the webhook is slow or gives no answer.
- **An API server that took a minute over a few Secrets:** a webhook for Secrets there does not answer, and its `failurePolicy` is `Ignore`.
  Lodia goes on, and is done sooner once you mend it.
- **A pod that has not loaded the file:** see why it does not run.
- **Room in etcd:** Lodia goes on after ten minutes, in which etcd compacts, and may wait so several times.
  If the message stays for three hours, [raise the quota](../runbooks/etcd-full.md).

To start another rotation meanwhile, delete the first object once its message says that the new key writes.
