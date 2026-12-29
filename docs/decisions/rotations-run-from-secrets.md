# A rotation runs from PKI's Secrets, and its object only asks for it

Decided 2026-12-09.

## Decision

- A `CredentialRotation` asks for one rotation of one credential.
  PKI writes what it asks into the Secret of the new CA: the object's UID, the time when the old CA leaves, and `Revoke`.
  From then on it reads that Secret, and of the object only a lowered `gracePeriodSeconds`.
- So deleting the object stops nothing.
  There is no way back once the new CA signs.
- That time can only be brought forward.
  The old CA can leave later: for [a fresh kubeconfig](staged-credential-rotation.md), and while PKI cannot write, as with another CA's key lost or a paused `ControlPlane`.
- While an object drives a rotation, every other one for the same credential is refused for good.
  If the driver is gone, the oldest object that asks for the same takes over.
- PKI marks each object that it has decided with `lodia.io/decided-uid`, and a marked one starts nothing.

## Why

- A GitOps prune or a lost object must not leave a retired CA trusted.
- A restore of the management cluster through its API gives every object a new UID and no status.
  Without the mark, every finished rotation would start again, and one with `Revoke` would cut off every node.

## Rejected

- **A finalizer on the object:** nothing waits for it.
- **Deleting finished objects after a while**, as etcd-druid does ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/etcdopstask.go#L110-L115)): GitOps would bring the object back, and it would rotate again.
- **A queue**, as KubeBlocks has ([type.go](https://github.com/apecloud/kubeblocks/blob/v1.0.2/apis/operations/v1alpha1/type.go#L128-L131)): a rotation that starts by itself a month later is a surprise.

## Consequences

- A copy of the Secret that is put back brings its rotation back, too.
  A copy from before the last rotation brings back the old CA.
- PKI creates a Secret that it has not found, and patches any other, locked on the version that it has read.
  So an operator that was stopped while another took over puts no old key over a new one.
- The patch removes each key that PKI does not write, whoever has put it there.
  A copy that the runbook puts back would otherwise keep an old time or record for ever.
  `<cp>-sa-keys` keeps them, since a `verify-*.pub` there is [the key of tokens](tokens-signed-by-a-sidecar.md) that still count, and so does a generation of etcd's certificates, which is immutable.
- A lost request CA is made again as soon as PKI can write one, by no rotation.
  So the one that was under way is over, and its object says `RecordLost`.

## Code

- `internal/controller/pki/rotation.go` — `request` is what a Secret holds, and `decide` chooses the object that drives.
- `rotationdriver_test.go` holds who drives and what is marked, and `TestDeletingTheObjectAtAnyStageChangesNothing` the rest.
- `api/policies/credentialrotations.yaml` — who may ask, and that the mark stays.
