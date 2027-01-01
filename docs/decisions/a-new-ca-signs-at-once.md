# A new CA signs at once, and the old one leaves last

Decided 2026-12-28.

## Decision

[Each CA](a-ca-for-each-purpose.md) is replaced by one rule, in two writes of the one Secret that holds it:

1. **The first** puts a new CA in the old one's place.
   The old key certifies it, and this link goes behind every certificate that the new CA signs.
   So whoever trusts only the old CA accepts them.
   The bundle that says whom the others trust, such as `<cp>-client-ca`, holds both.
2. **The last** takes the old CA out of the Secret, and then out of that bundle.

What each CA adds is when the last write may come:

- **The cluster CA:** the servers show the new one's certificates, the tenant has it, and [no node is asked](the-cluster-ca-waits-for-no-node.md).
- **The client CA:** Lodia and the components show the new one's.
- **etcd's CA:** every member and the API servers show certificates of the new one, over [two generations](etcds-certificates-are-generations.md).
- **The front proxy's CA:** its new certificate is written.
- **The request CA:** the grace is over.
  It ends 25 hours after the new one was made at the latest, for nothing that an old one signed is valid then.

**The kubelet signer** takes one write more, since a kubelet shows its own certificate alone.
A new one waits in the Secret until every API server trusts it, and then signs.
The old one leaves 30 days later, when nothing that it signed is valid, or after the shorter grace that an object names.

With a grace of 0 it leaves first: `<cp>-client-ca` holds the new one alone from the start.
That signs once every API server has restarted for it, so nobody gets a certificate of the new signer for one of the old.
One in place of a lost signer waits for that restart, too, since the lost Secret may have told of a 0.

Lodia renews the signer and the request CA by the same writes.

**A new CA is younger than every one that is there.**
So one that is older than what is trusted, and not among it, is an old copy, and counts as lost.

A lost CA certifies nobody, so the next one signs later:

- **the cluster CA** after [a grace for the nodes](the-cluster-ca-waits-for-no-node.md),
- **the client CA** once `<cp>-client-ca` has held it for five minutes,
- **etcd's CA** once all have started with both,
- **the front proxy's** once [the tenant's copy](trust-ends-with-a-restart.md) has it.

## Why

- The API server verifies a client's certificate through whatever the client sends behind it ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L154-L163)).
- Whoever has the front proxy's certificate names any user and groups to the API server ([requestheader.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/authentication/request/headerrequest/requestheader.go#L121-L141)), so its old CA waits for no replica.
- The controller manager answers a kubelet with the certificate alone ([signer.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/certificates/signer/signer.go#L201-L217)), so a link would not reach the API server.
- An API server has a changed bundle once the kubelet has updated the mounted file, about a minute later ([secret.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/configuration/secret.md?plain=1#L538-L553), [defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubelet/apis/config/v1beta1/defaults.go#L76-L77)).
- A kubelet shows its certificate until it expires ([certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L392-L400)), after 30 days at most, and gets no other one while it is refused.

## Rejected

- **Trusting the new CA before it signs**, as [Gardener](https://github.com/gardener/gardener/blob/v1.155.4/docs/usage/shoot-operations/shoot_credentials_rotation.md?plain=1#L152-L160) does in stages with its server certificates.
  It needs a second place for the new CA, and a crash between two stages leaves a half of one.
- **A link to every CA there has been:** each certificate would grow with each rotation.
- **Both signers trusted with a grace of 0:** it would renew a stolen certificate.
- **A grace of the kubelet signer lowered to 0:** a stolen certificate may have been renewed by then, so a 0 takes an object of its own.

## Consequences

- **The Secret of a CA is written before anything that is derived from it**, also when the old CA leaves.
  So a second operator decides the same, whatever its clock says.
- **The bundle takes a certificate only once its key is stored.**
  Before that rule, each run with a refused write added one more, and at about 1,150 an API server refuses every handshake ([#46](https://github.com/lodia-io/lodia/pull/46)).
- A rotation of the client CA or of the kubelet signer restarts the API server once, [when the old one leaves](trust-ends-with-a-restart.md).

## Code

- `internal/controller/pki/rule.go` — the rule, and `clientwalk_test.go` and `signerwalk_test.go`, which have it meet events in every order.
- `clusterca.go`, `clientca.go`, `signer.go`, `requestca.go`, `internalcas.go` and `etcdca.go` beside it — what each adds.
- `test/e2e/rotation_nightly_test.go` — each under two nodes.
