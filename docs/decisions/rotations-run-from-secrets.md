# A rotation runs from PKI's Secrets, and its object only asks for it

Decided 2026-12-28.

## Decision

- A `CredentialRotation` asks for [a new CA](a-new-ca-signs-at-once.md) or [ServiceAccount key](the-serviceaccount-key-in-three-steps.md) in place of one that is there or lost, or for [an encryption key](no-encryption-key-ever-leaves.md).
  The write that makes it records what was asked in the same Secret: the UIDs of the objects and the grace.
  From then on the rotation goes by that Secret, and of its objects only by a lowered `gracePeriodSeconds`.
  What follows holds for keys, too, but a lost encryption key is replaced for no object.
- **One object replaces one credential**, and waits for no other's, but where [the signer and the bundle](lost-keys-are-put-back.md) are both lost, or a restart waits for [a lost Secret](upgrades-and-maintenance-windows.md#consequences).
- Deleting the object stops nothing.
- **Every object gets a CA that is younger than itself.**
  It never takes over a rotation under way, so `Completed` means that nothing older than the object is trusted but what its message names.
- **One rotation at a time for a CA.**
  Another object waits as `RotationInProgress`, and starts by itself once each object that the Secret names is `Completed` or refused, or what a deleted one began is over.
  Lodia's own renewal names none, so an object begins beside it once the new CA signs.
  One rotation then serves all that wait, with the shortest grace among them.
- The shorter grace of a waiting object counts for the rotation under way, too.
  One of the kubelet signer takes only a 0 from it, since only its own object knows which nodes are left.
- **The first credential is for nobody.**
  An object from before it gets another once there is an `Etcd`, so that its message can speak of an old one.
  The cluster CA alone is replaced earlier, since [an empty etcd waits for it](etcd-data-belongs-to-a-uid.md).
- **What is lost is replaced once an object that waits says `ifLost: Replace`**, and until then each is `WaitingForCertificates`.
  That is the owner's word that no copy will come, and it counts for all that wait.
  Once the object's own grace has begun it counts no more, since by then [the keys are copied again](../operate/ca-keys.md#copy-them).

## Why

- A GitOps prune or a lost object must not leave a retired CA trusted.
- A grace left out is 25 hours, an hour more than the longest `KubeconfigRequest`.
  For the cluster CA and the kubelet signer it is 30 days, since it can only be lowered later.

## Rejected

- **A finalizer on the object:** nothing waits for it.
- **Deleting finished objects after a while**, as etcd-druid does ([etcdopstask.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/api/core/v1alpha1/etcdopstask.go#L110-L115)): GitOps would bring it back to rotate again.
- **Refusing an object while another rotates:** it would stay in Git and do nothing.
  A queue, as KubeBlocks has ([type.go](https://github.com/apecloud/kubeblocks/blob/v1.0.2/apis/operations/v1alpha1/type.go#L128-L131)), starts it up to a month later.
- **Taking over the rotation under way:** its CA can be older than the leak.
- **A mark on each object that Lodia has acted on**, so that a restored one rotates nothing again.
  After a restore from a snapshot [the newest keys](../operate/ca-keys.md#the-management-cluster-itself), put back, name the objects that they served.
- **Beginning the next rotation while the API servers restart:** its Secret would name the objects of both, and one of the first could end the grace of the second.

## Consequences

- A Secret lost midway and put back brings its rotation back.
  Without a copy its objects wait as if it had never begun.
- PKI creates a Secret that it has not found, and patches any other, locked on the version it read.
  So an old leader puts no old key over a new one.
- The patch removes each key that PKI does not write, so no old time or record stays.
- Once there is an `Etcd`, Lodia renews the request CA and the kubelet signer when the rotation before is over, and at once where one is lost or has ended.
  Before that it renews neither: a signer that is due then was put back, and the nodes' certificates are of it.

## Code

- `internal/controller/pki/record.go` — what a Secret records, and `rotation.go`, which objects wait and what each says.
- `queuewalk_test.go` tries every order of objects and losses, `rotationdriver_test.go` holds who starts, and `iflost_test.go` what a loss waits for.
- `api/policies/credentialrotations.yaml` — who may ask.
