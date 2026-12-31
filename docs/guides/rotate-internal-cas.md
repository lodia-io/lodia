---
description: "Replace the CAs that a hosted control plane keeps for itself, those of etcd, the front proxy and the tunnel, after a leak or a loss."
---

# Rotate the internal CAs

These are the CAs of etcd, of the front proxy, by which extension API servers know the API server, and, behind a Gateway, of the tunnel.
No node and no kubeconfig trusts one, so nobody has to join again.

Rotate them when one of their keys or certificates has leaked, such as the Secret `<cluster>-cakey-etcd` or `<cluster>-apiserver-etcd-client`.
Behind a Gateway do it after a machine was stolen, too, since every node has a certificate of the tunnel's.
First [cut the machine off](rotate-credentials.md#when-the-nodes-have-to-join-again), or it gets the new certificate as well.
When a key is lost, [put its newest copy back](../runbooks/ca-key.md), or if there is none, add `ifLost: Replace` to the `spec`.

One object replaces them all:

```yaml
apiVersion: lodia.io/v1alpha1
kind: CredentialRotation
metadata:
  name: prod-eu-internal-cas-2026-12
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
  credential: InternalCAs
  requestedBy: alice
```

```sh
kubectl -n team-a wait credentialrotation/prod-eu-internal-cas-2026-12 --for=condition=Ready --timeout=1h
```

It takes some 20 minutes.
Then [copy the CA keys](../operate/ca-keys.md) again.

## Who notices

- **The API with a single etcd.**
  etcd restarts twice, or three times if its old key was lost, and takes the API with it, each time for about 20 seconds.
- **The pods of a node that was cut off meanwhile**, behind a Gateway.
  Once the node is back, they reach the API up to two minutes later.
- **Extension API servers, or pods behind a Gateway**, for some minutes, if the key of the front proxy or of the tunnel was lost with its `-ca` or `-client` Secret.
- **Some extension API servers**, as below.

## Extension API servers

Most read the CA of the front proxy from the cluster, and need nothing.

One with a `--requestheader-client-ca-file` of its own goes on trusting the old CA until you give it the new one, `ca.crt` in the Secret `<cluster>-front-proxy-ca`.
If the old key was lost, it refuses the API server until then.

What any of them has open from before, such as a watch, lasts until it restarts.
So after a leak, restart each one once the object is `Completed`.
