# A rotation of the cluster CA waits for no node

Decided 2026-12-28.

## Decision

The cluster CA is replaced [by the rule of every CA](a-new-ca-signs-at-once.md).
A node keeps the CA that `kubeadm join` wrote, and only its owner can change that.
So Lodia never asks a node which CA it trusts.

- **With the old key** nobody is cut off, and nothing ends.
  A link behind each certificate has the nodes accept the new CA.
  The old one leaves `<cp>-ca-bundle` once every server of the control plane shows a certificate of the new one, and the tenant has it.
  `Completed` then says who still trusts the old one.
- **Without it** the object has to say [`ifLost: Replace`](rotations-run-from-secrets.md).
  There is no link, so the owner gets a grace to replace every node and every kubeconfig, 30 days unless the object says less.
    1. The tenant is told both CAs, and the servers go on with their certificates of the old one.
    2. A quarter of an hour after the tenant has the new CA the grace begins, and `Prepared` says since when a node trusts it.
    3. When the grace is over the new CA signs, the API servers and a scheduler before 1.36 restart, and the old CA leaves.
- **A certificate that cannot wait** is signed by the new CA alone.
  It is lost, ends in a quarter of an hour, or lacks an address of the endpoint.
- **The old key put back meanwhile** heals it: the old CA signs again at once.
- **Before the first `Etcd`** nobody trusts a CA yet, so a new one stands alone.

The tenant has a CA once it is in the `kube-root-ca.crt` of `kube-system`, as pods read it, and then in `cluster-info`, which `kubeadm join` reads.
Tenant then puts the bundle's time into `status.addons.clusterCATime`.
While a release waits, `cluster-info` gets the new CA alone, and an edit is undone.

## Why

- A kubelet reads the CA of its kubeconfig once, when it starts ([transport.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/certificate/transport.go#L82-L83)).
- `kubeadm join` reads `cluster-info` first, and then gives the kubelet four minutes to start and five to get its certificate ([constants.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubeadm/app/constants/constants.go#L228-L242)).
  So a node that joins in the quarter of an hour may know the old CA alone.
- The controller manager reads the bundle as it starts, and publishes it as `kube-root-ca.crt` ([certificates.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kube-controller-manager/app/certificates.go#L266-L283)).
  So it restarts for each change of the bundle, and `wait-secrets` holds it until the kubelet [has brought that](an-api-server-waits-for-etcd.md).
- It also signs `cluster-info` for each token, and `kubeadm join` fails on a signature of other content ([token.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubeadm/app/discovery/token/token.go#L183-L185)), or where its second read differs from its first ([token.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubeadm/app/discovery/token/token.go#L140-L144)).
  So `cluster-info` changes only once the new one is at work.
  A join between that write and the signature still fails, and goes through when run again.
- `kubeadm join` refuses a `cluster-info` with no CA whose hash it was given ([token.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubeadm/app/discovery/token/token.go#L190-L209)).
  The hashes are of the bundle, so the two always share a CA.
- A client checks a certificate only as it connects.
  Without the restart after the grace, a node that was missed would be cut off one day.
- client-go reads a changed CA file again only from 1.36 ([known_features.go](https://github.com/kubernetes/client-go/blob/v0.36.0/features/known_features.go#L115)), and so does the scheduler.

## Rejected

- **Waiting until every node trusts the new CA**: nothing in the cluster says so for certain, and one node switched off would hold it for ever.
- **An agent that changes the CA on the nodes**: Lodia [has none there](nodes-join-with-kubeadm.md).
- **An end to the links by order**: it would cut off the nodes that were missed, and protect no better than replacing them.
- **Cutting every node off at once when the key is lost**: the old certificates are valid for months, and that time is the owner's.

## Consequences

- Lodia looks into no other namespace: where the tenant refuses the new `kube-root-ca.crt`, pods go on with the old CA, and nothing says so.
- After a leak nobody is safe before the owner has [replaced the nodes](../guides/rotate-cluster-ca.md#after-the-rotation).
- A certificate carries four links, so the fifth rotation cuts off a node that followed none of the four before it.
- A held controller manager keeps the old CA in the bundle, and the messages say so.

## Code

- `internal/controller/pki/clusterca.go` — when the CA signs and the old one leaves.
  `clusterwalk_test.go` and `clusterrotation_test.go` hold it.
- `internal/controller/tenant/clusterca.go` — `cluster-info` and `clusterCATime`.
