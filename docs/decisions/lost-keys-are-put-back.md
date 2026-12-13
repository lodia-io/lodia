# A lost key is reported and put back, not made again

Decided 2026-11-29.

## Decision

PKI makes a CA, the ServiceAccount key and the encryption key only for a tenant that has never run.
If one is lost or damaged later, `CertificatesReady` says `CAMissing` or `SecretUnreadable`, and nothing that it signs is written until a person [puts it back](../runbooks/ca-key.md).

Three are not like that:

- **The request CA** is made again at once, unless the client CA cannot sign, or the kubelet signer and the bundle are lost together.
- **The kubelet signer** is replaced [in stages](staged-credential-rotation.md), as long as the client bundle is there.
- **The client CA** is replaced by a `CredentialRotation`, and by nothing else.

## Why

- A new key in place of a lost one cuts off everything that trusts the old one.
  Lodia used to make it and report `Issued`, while every node, every token or the encrypted data was lost.
- A tenant has run if it has etcd certificates of its own, since the first pass writes those last, after every CA and key.
- A new request CA cuts off nobody: the bundle keeps the old one until all that it signed has expired.
  To wait for a person would lock people out for one deleted Secret.
- The CAs of the front proxy and the tunnel would mend by themselves.
  They wait, too, so that the loss of all CAs is seen, and put back from one copy.

## Consequences

- **The etcd certificates have to stay the last thing that a first pass writes.**
  A key that came after them would be taken for lost if that pass failed in between.
- **`<cp>-client-ca` is the one record of what the running API servers trust.**
  So a rotation never writes one of its own, and does not start without it.
  If it is lost, PKI writes it again as it was, from `replaced.crt` in the Secrets of the kubelet signer and the request CA.
  If the signer is gone as well, PKI writes neither: the pods still use a signer that no Secret names.
- The bundle keeps ten replaced kubelet signers and ten replaced request CAs at most, so that a Secret which is deleted again and again does not grow it for ever.
  One more cuts off what the oldest signed.
- A rotation over a client CA whose key alone is lost keeps the nodes.
  If the CA has expired, every node has to join again.

## Code

- `internal/controller/pki/secrets.go` — `ca` and `controlledEtcdGeneration` tell a lost CA from a new tenant, and `clientBundle` writes the bundle again.
- `TestNoCAOrKeyIsCreatedBesideAnEtcdGeneration` and `TestALostClientCABundleIsWrittenAsItWas` hold it, and `rotationlost_test.go` the rotations over a lost CA.
