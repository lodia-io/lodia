# ServiceAccount tokens are signed by a sidecar, `lodia-signer`

Decided 2026-10-25.

## Decision

- `lodia-signer` runs in each API server pod, and signs every ServiceAccount token that kube-apiserver asks it for, over a Unix socket.
- It reads the Secret `<cp>-sa-keys`, which the builder writes: `signing.key` signs, and each `verify-*.pub` is only published, so that tokens of that key are accepted.
  It takes up a changed Secret without a restart.
  But it begins with none from before [the restart](trust-ends-with-a-restart.md) that its pod is for, by the time beside the keys.
  A kubelet can mount [an older copy](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/util/manager/watch_based_manager.go#L315-L343), and a `watch` that a dropped key opens there would run on.
- Neither kube-apiserver nor the controller manager gets a key.

## Why

- kube-apiserver reads a ServiceAccount key [only at its start](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubeapiserver/options/authentication.go#L620-L633), so a new key would restart every API server.
  Kubernetes lets an external signer do it instead, for that very reason ([KEP-740](https://github.com/kubernetes/enhancements/blob/master/keps/sig-auth/740-service-account-external-signing/README.md)).
- The feature is on in every minor that Lodia runs, and cannot be turned off since 1.36 ([kube_features.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/features/kube_features.go#L1612-L1616)).

## Rejected

- **Several keys in files of kube-apiserver's own:** each step of a rotation would restart every API server.

## Consequences

- [A rotation of the key](the-serviceaccount-key-in-three-steps.md) is three writes of that one Secret, and one restart for the old key's end.
- Secrets of the type `kubernetes.io/service-account-token` stay empty: the controller manager fills them only with the key ([service_accounts.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-controller-manager/app/service_accounts.go#L49-L52)).
  `kubectl create token` takes their place.
- The signer lets a token live for 8,760 hours at most, and the time that an old issuer stays accepted is counted from that ([service-account-issuer](service-account-issuer.md)).

## Code

- `cmd/lodia-signer`, `internal/signer` — the sidecar.
  `TestRotationUnderARunningAPIServer` takes one kube-apiserver through all three steps.
- `internal/volumewatch` — how the sidecar and [the tunnel](apiserver-proxy.md) follow a mounted directory, also on a node with no inotify instance left.
- `internal/sakeys` — what the Secret may hold.
  The builder reads it there, too, for the public documents.
