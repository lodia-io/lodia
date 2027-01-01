---
description: "Replace the CA of a hosted control plane's etcd after a leak or a loss, and what the API notices."
---

# Rotate etcd's CA

The members of etcd and the API servers know each other by this CA.
No node and no kubeconfig trusts it, so nobody has to join again.

Rotate it when its key or a certificate of it has leaked, such as the Secret `<cluster>-cakey-etcd` or `<cluster>-apiserver-etcd-client`.
When the key is lost, [put its newest copy back](../runbooks/ca-key.md), or if there is none, add `ifLost: Replace` to the `spec`.

```yaml
apiVersion: lodia.io/v1alpha1
kind: CredentialRotation
metadata:
  name: prod-eu-etcd-ca-2026-12
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
  credential: EtcdCA
  requestedBy: alice
```

```sh
kubectl -n team-a wait credentialrotation/prod-eu-etcd-ca-2026-12 --for=condition=Ready --timeout=1h
```

It takes some 20 minutes.
Then [copy the CA keys](../operate/ca-keys.md) again.

## Who notices

With three members, nobody: they restart one after another.
Only a Prometheus that [scrapes them](../operate/monitor.md#etcds-own-metrics) with a copy of `<cluster>-apiserver-etcd-client` is refused, until it has the new one.

A single etcd restarts twice, or three times if its old key was lost, and takes the API with it, each time for about 20 seconds.
Lodia waits with each restart until the backups of that etcd work.

If certificates of etcd were lost together with the key, its members may [refuse each other](../operate/troubleshooting.md#etcds-members-refuse-each-other) until you delete them.
