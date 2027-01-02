---
description: "Replace the front-proxy CA of a hosted control plane after a leak or a loss, and what its extension API servers need."
---

# Rotate the front-proxy CA

Extension API servers, such as metrics-server, know the API server by this CA.
No node and no kubeconfig trusts it, so nobody has to join again.

Rotate it when the Secret `<cluster>-cakey-front-proxy` or `<cluster>-front-proxy-client` has leaked: whoever has one can act as any user.
If somebody may have used it, [that is not enough](rotate-credentials.md#if-it-may-have-been-used).
When the key is lost, [put its newest copy back](../runbooks/ca-key.md), or if there is none, add `ifLost: Replace` to the `spec`.

```yaml
apiVersion: lodia.io/v1alpha1
kind: CredentialRotation
metadata:
  name: prod-eu-front-proxy-ca-2026-12
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
  credential: FrontProxyCA
  requestedBy: alice
```

```sh
kubectl -n team-a wait credentialrotation/prod-eu-front-proxy-ca-2026-12 --for=condition=Ready --timeout=1h
```

It takes some fifteen minutes.
Then [copy the CA keys](../operate/ca-keys.md) again.

## Extension API servers

Most read this CA from the cluster, and need nothing.
If the key was lost together with the Secret `<cluster>-front-proxy-ca` or `-client`, they refuse the API server for some minutes.

One with a `--requestheader-client-ca-file` of its own goes on trusting the old CA until you give it the new one, `ca.crt` in the Secret `<cluster>-front-proxy-ca`.
If the old key was lost, it refuses the API server until then.

What any of them has open from before, such as a watch, lasts until it restarts.
So after a leak, restart each one once the object is `Completed`.
