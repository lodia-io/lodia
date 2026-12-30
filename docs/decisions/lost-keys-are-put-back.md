# A lost key is reported and put back, not made again

Decided 2026-11-29.

## Decision

PKI makes a CA, the ServiceAccount key and the encryption key only for a tenant that has never run.
If one is lost or damaged later, `CertificatesReady` says `CAMissing` or `SecretUnreadable`, and nothing that it signs is written until a person [puts it back](../runbooks/ca-key.md).

Some are not like that:

- **The request CA** is made again at once, as long as the client bundle can be written.
- **The kubelet signer** is replaced [in five minutes](a-new-ca-signs-at-once.md), as long as the client bundle is there.
- **The client CA, the cluster CA and the ServiceAccount key** are replaced by a `CredentialRotation`, and by nothing else.

The encryption key is replaced by nothing, for what it encrypted would be lost.
A file that is there but [lacks a key that a Secret needs](no-encryption-key-ever-leaves.md) is reported as one that is lost.

## Why

- A new key in place of a lost one cuts off everything that trusts the old one.
  Lodia used to make it and report `Issued`, while every node, every token or the encrypted data was lost.
- A tenant has run if it has etcd certificates of its own, since the first run writes those last, after every CA and key.
  For the encryption key it has run if it has an Etcd or a volume of one, for the Secrets in it outlast those certificates.
- Only the owner can know that no copy will come, and without one [every node has to be replaced](the-cluster-ca-waits-for-no-node.md).
- A new request CA cuts off nobody: the bundle keeps the old one until all that it signed has expired.
  To wait for a person would lock people out for one deleted Secret.
- The CAs of the front proxy and the tunnel would mend by themselves.
  They wait, too, so that the loss of all CAs is seen, and put back from one copy.

## Consequences

- **The etcd certificates have to stay the last thing that a first run writes.**
  A key that came after them would be taken for lost if that run failed in between.
- **`<cp>-client-ca` is the one record of what the running API servers trust.**
  If it is lost, PKI writes it again as it was, from the Secrets of the client CA, the kubelet signer and the request CA.
  If the signer is gone as well, PKI writes neither: the pods still use a signer that no Secret names.
  Only a rotation with `Revoke` and a grace of 0 goes on without the two, since it cuts every node off anyway.
  It waits for none under way, whose objects then say `RecordLost`.
- A `Revoke` with a grace does not start without the bundle, and holds no other object: nobody could tell which nodes the grace is for.
- A rotation in place of a lost client CA keeps the nodes, unless it is a `Revoke`.
- `<cp>-ca-bundle` tells which cluster CA the nodes trust, and where that is lost, the kubeconfigs of the components do.
  If all are gone, the new CA signs at once.

## Code

- `internal/controller/pki/secrets.go` — `ca` and `controlledEtcdGeneration` tell a lost CA from a new tenant, `Seen.NoEtcdYet` a lost encryption key, and `clientBundle` in `clientca.go` writes the bundle again.
- `TestNoCAOrKeyIsCreatedBesideAnEtcdGeneration` and `TestALostClientCABundleIsWrittenAsItWas` hold it, and `rotationlost_test.go` the rotations over a lost CA.
