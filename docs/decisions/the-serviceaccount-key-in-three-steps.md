# A new ServiceAccount key is published before it signs, and the old one leaves with a restart

Decided 2026-12-30.

## Decision

[A `CredentialRotation`](rotations-run-from-secrets.md) with `credential: ServiceAccountKey` takes three writes of `<cp>-sa-keys`:

1. **Add:** the next key waits in the Secret, and its public half is published.
2. **Use:** the next key signs.
   The private half of the old one goes, and its public half stays for the grace.
3. **Drop:** the old key goes, and [every API server restarts](trust-ends-with-a-restart.md).

**The next key signs once whoever checks its tokens has it.**
For the API servers that is five minutes after the write.
Where an issuer has documents that somebody outside reads, it is an hour more.
Lodia publishes [the public ones](public-discovery.md) itself, so there the time counts from when they hold the key.

A grace left out is 25 hours, and a grace of 0 takes one write from any step.

A lost key is replaced in one write, too, for [an object that says `ifLost: Replace`](rotations-run-from-secrets.md).

The Secret names the key that signs in an annotation, by which Lodia asks at once for new [tokens of components](a-credential-per-component.md).

## Why

- No key can vouch for another, as [a CA does](a-new-ca-signs-at-once.md): whoever checks a token needs the very key.
- `lodia-signer` has a changed Secret as soon as its kubelet does, and kube-apiserver asks it for a key that it does not know ([keycache.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/serviceaccount/externaljwt/plugin/keycache.go#L103-L125)).
  So a token is refused only where the signer of another replica is still behind.
- A cloud may keep the public documents for an hour, by the `max-age` that they come with.
- A kubelet renews a token after a day at the latest ([token_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/token/token_manager.go#L172-L200)).
- A token is checked only when a request begins, and a client names the length of its `watch` itself ([get.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/endpoints/handlers/get.go#L271-L278)).
  Without a restart, whoever has the old key could go on reading for as long as the pod lives.

## Rejected

- **A grace of a year**, as long as a token can live: the thief of the key would have it, too.
- **A grace of 0 as the way after a leak:** it refuses every pod until its kubelet renews the token.
  [The guide](../guides/rotate-serviceaccount-key.md) has the kubelets restart first.
- **The hour counted from the write of the Secret:** a quota or a policy can hold the documents up.

## Consequences

- During the grace a token of the old key still gets one of the new, good for up to a year, and no object shows it ([token.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/registry/core/serviceaccount/storage/token.go#L269-L305)).
  So a rotation does not clean a cluster in which somebody has used the key, as after a leaked [`ClusterAdmin` token](a-credential-per-component.md).
- A lower grace is not written while the next key waits, since that wait counts from the last write of the Secret.
- With an issuer that the platform serves, only a person can add the key to its documents, and [the object says](../guides/workload-identity.md#if-you-serve-the-documents-yourself) which, and from when that signs.
- An old copy of the Secret that is put back after the end makes the old key sign again, and nothing tells it from a new one.

## Code

- `internal/controller/pki/serviceaccountkey.go` — the record, its steps and what the object says.
  `keywalk_test.go` takes the steps through every order of stops, late files, losses and copies, and `serviceaccountkey_test.go` through a kube-apiserver.
- `internal/controller/workloads/documents.go` — which keys the documents hold, and since when.
