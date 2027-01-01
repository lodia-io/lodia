# A rotation runs from PKI's Secrets, and its object only asks for it

Decided 2026-12-28.

## Decision

- A `CredentialRotation` asks for [a new CA](a-new-ca-signs-at-once.md) or [ServiceAccount key](the-serviceaccount-key-in-three-steps.md) in place of one that is there or lost, or for [an encryption key](no-encryption-key-ever-leaves.md).
  The write that makes it records what was asked in the same Secret: the UIDs of the objects and the grace.
  From then on the rotation goes by that Secret, and of its objects only by a lowered `gracePeriodSeconds`.
  What follows holds for keys, too, but a lost encryption key is replaced for no object.
- **One object replaces one credential**, and waits for no other's.
- Deleting the object stops nothing.
- **Every object gets a CA that is younger than itself.**
  It never takes over a rotation under way, so `Completed` means that nothing older than the object is trusted but what its message names.
- **One rotation at a time for a CA.**
  An object that comes in the middle waits as `RotationInProgress`, and starts by itself once each object that the Secret names is `Completed`, refused or deleted.
  One rotation then serves all that wait, with the shortest grace among them.
- The shorter grace of a waiting object counts for the rotation under way, too.
  One of the kubelet signer takes only a 0 from it, since only its own object knows which nodes are left.
  One of the cluster CA does once its object is gone.
- **What is lost is replaced once an object that waits says `ifLost: Replace`,** and the cluster CA for such objects alone.
  That is the owner's word that no copy will come.
  Until then it is `WaitingForCertificates`.
- PKI marks each object that a Secret names or that it refuses with `lodia.io/decided-uid`, and a marked one starts nothing.

## Why

- A GitOps prune or a lost object must not leave a retired CA trusted.
- A restore of the management cluster through its API gives every object a new UID and no status.
  Without the mark, every finished rotation would start again, one that cuts off every node among them.
- After a second leak during a rotation nothing has to be deleted: another object says how long the old CAs may live.
- A grace left out is 25 hours, an hour more than the longest `KubeconfigRequest`.
  For the cluster CA and the kubelet signer it is 30 days, since it can only be lowered later.
- Neither age nor status tells that an object was made for a loss, as after a pause.

## Rejected

- **A finalizer on the object:** nothing waits for it.
- **Deleting finished objects after a while**, as etcd-druid does ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/etcdopstask.go#L110-L115)): GitOps would bring the object back, and it would rotate again.
- **Refusing an object while another rotates:** it would stay in Git and never do anything.
  A queue, as KubeBlocks has ([type.go](https://github.com/apecloud/kubeblocks/blob/v1.0.2/apis/operations/v1alpha1/type.go#L128-L131)), starts a rotation up to a month later, and the object says when.
- **Taking over the rotation under way:** its CA can be older than the leak.
- **Beginning the next rotation while the API servers restart:** its Secret would name the objects of both, and one of the first could end the grace of the second.

## Consequences

- A Secret lost midway and put back brings its rotation back.
  Without a copy its objects say `RecordLost`, or for the encryption key `WaitingForCertificates`.
- PKI creates a Secret that it has not found, and patches any other, locked on the version it read.
  So an operator that another took over from puts no old key over a new one.
- The patch removes each key that PKI does not write, so no old time or record stays.
  A generation of etcd's certificates keeps them, since it is immutable.
- Lodia renews the request CA and the kubelet signer by itself once the rotation before it is over, and replaces one that is lost or has ended at once.
  If an object waits, that rotation is for the object.

## Code

- `internal/controller/pki/record.go` — what a Secret records, and `rotation.go`, which objects wait and what each says.
- `queuewalk_test.go` has objects come, go and lose their record in every order, `rotationdriver_test.go` holds who starts and what is marked, and `iflost_test.go` what a loss waits for.
- `api/policies/credentialrotations.yaml` — who may ask, and that the mark stays.
