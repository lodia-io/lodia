# A new CA is trusted before it signs, and the old one leaves last

Decided 2026-10-25.

## Decision

PKI replaces a kubelet signer in three steps, each in [a run](one-controller-builds-a-control-plane.md) of its own:

1. The new signer goes into a Secret that no pod mounts.
2. The next run adds it to the API server's bundle, `<cp>-client-ca`.
3. Once PKI has left the bundle unchanged for five minutes, the new signer takes the old one's place and signs.

It does so by itself, at two thirds of a signer's life or when one is lost.

A `CredentialRotation` replaces [the client CA](a-ca-for-each-purpose.md) in the same three steps, with a kubelet signer of the new CA's own beside it.
Then both CAs are trusted until the last kubeconfig that PKI wrote is fifteen minutes old.

The nodes keep working, since the new CA certifies the old kubelet signers for another 30 days.
With `kubeletCertificates: Revoke` it does not, and every node that still shows a certificate of an old signer has to join again.
Of the client CA's rotations only this one may ask for a grace, of up to 30 days, for which both CAs stay trusted.

A new request CA signs as soon as the bundle holds it, and the old ones leave at the end of the grace.
No other rotation is built.

## Why

- The controller manager signs with a new signer as soon as its file changes ([dynamic_serving_content.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_serving_content.go#L151-L200)).
  An API server trusts it only once the kubelet has updated the mounted bundle, about a minute later ([secret.md](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/concepts/configuration/secret.md?plain=1#L538-L553), [defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/kubelet/apis/config/v1beta1/defaults.go#L76-L77)).
  In one step, a node that joins or renews in between would be refused.
  Five minutes leave room for a slow kubelet.
- A kubelet shows its certificate until it expires ([certificate_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/util/certificate/certificate_manager.go#L392-L400)), after 30 days at most, and gets no other one while it is refused.
  So the old signers have to outlive their CA.
- Lodia's own clients take up a new kubeconfig within fifteen minutes, and until then they need the old CA.
  But for the nodes nobody else has a certificate of the client CA, so without `Revoke` a grace would wait for nothing.

## Rejected

- **Five minutes from the signer's issue:** a write of the bundle that fails for a while would leave less.
- **Asking each API server whether it trusts the new CA:** PKI knows when it last wrote the bundle.
- **Waiting until every kubelet has renewed:** 30 days, even for a leaked kubeconfig.
- **Certifying an old signer until its own end:** for up to a year, nothing could stop whoever holds its key.
- **Dropping the old signers when the new CA takes over:** the API server would restart twice.

## Consequences

- **The new CA takes over in a fixed order:** the CA into `<cp>-cakey-client`, its signer into `<cp>-kubelet-signer`, then the staged Secrets are deleted.
  Only then PKI writes the bundle, and the kubeconfigs last, so the fifteen minutes cover the new signer, too.
  A run that finds this half done finishes it before anything else.
- **The bundle takes a certificate only once its key is stored.**
  Before that rule, each run with a refused write added one more, and at about 1,150 an API server refuses every handshake ([#46](https://github.com/lodia-io/lodia/pull/46)).
- The API server restarts once in a rotation, [when the old CA leaves](trust-ends-with-a-restart.md).
- A kubeconfig that a new request CA signs in its first minute is refused at first.
- A controller manager that starts while a lost signer is being replaced does not run until the five minutes are over.
- What is not built has an order, too, as [the ServiceAccount key](tokens-signed-by-a-sidecar.md) has:
    - **Encryption key:** every API server knows the new key before it comes first, and every Secret is rewritten before the old one goes.
    - **The CAs of etcd, the front proxy and the tunnel:** the new one is trusted first.
      At the end the tunnel restarts, since it checks a certificate only when a session opens.
    - **Cluster CA:** the owner first adds the new one on every node.

## Code

- `internal/controller/pki/secrets.go` — `stage`, the three steps, and `clientBundle`, what the bundle keeps.
  `signer_test.go` refuses each of their writes in turn.
- `internal/controller/pki/rotation.go` — the client CA and the request CA.
  `TestThePromotionWritesTheClientCAThenItsSignerThenDeletesTheStagedSecret` holds the order.
- `test/e2e/rotation_nightly_test.go` — a rotation under two nodes, every night.
