---
description: "Replace the client CA of a hosted Kubernetes cluster after its key or a kubeconfig of its control plane leaked, or after its key was lost."
---

# Rotate the client CA

This CA signs the kubeconfigs of Lodia and of the control plane's components.
Whoever has its key can act in the cluster as anybody.

Rotate it when that key has leaked, which is the Secret `<cluster>-cakey-client`, or one of those kubeconfigs.
If somebody may have used it, [that is not enough](rotate-credentials.md#if-it-may-have-been-used).
If the key is lost, [put its newest copy back](../runbooks/ca-key.md), or if there is none, add `ifLost: Replace` to the `spec`.

```yaml
apiVersion: lodia.io/v1alpha1
kind: CredentialRotation
metadata:
  name: prod-eu-client-ca-2026-12
  namespace: team-a
spec:
  controlPlaneRef: {name: prod-eu}
  credential: ClientCA
  requestedBy: alice
```

```sh
kubectl -n team-a wait credentialrotation/prod-eu-client-ca-2026-12 --for=condition=Ready --timeout=1h
```

It takes about half an hour, and then every copy of the old kubeconfigs is refused.
No node notices, and no person: [what a `KubeconfigRequest` gave](rotate-credentials.md#a-leaked-kubeconfig) has a CA of its own.

Then [copy the CA keys](../operate/ca-keys.md) again.
