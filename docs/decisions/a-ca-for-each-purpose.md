# A tenant has a CA for each purpose

Decided 2026-10-25.

## Decision

| CA | What it signs | Who trusts it | Life |
|---|---|---|---|
| cluster CA | what the API server, konnectivity and [the tunnel](apiserver-proxy.md) serve with, and the certificate that the API server shows to kubelets | every client and every node | 30 years |
| client CA | the certificates that Lodia and the control plane's components sign in with | the API server | 30 years |
| kubelet signer | the kubelets' client certificates | the API server | a year |
| request CA | the kubeconfigs of [`KubeconfigRequest`s](short-lived-kubeconfigs.md) | the API server | a year |
| front-proxy CA | what the API server shows to extension API servers | the API server and extension API servers | 30 years |
| etcd CA | etcd's certificates, and the API server's one for etcd | etcd and the API server | 30 years |

The controller manager, the scheduler and the tenant's extension API servers check clients by the same four as the API server, from the client CA to the front-proxy CA.

Each is a root of its own.
The kubelet signer is the only one whose key is in a pod, the controller manager's.

## Why

- A routine rotation must not touch a node.
  The CA that a node trusts is in files that `kubeadm join` wrote, and only the node's owner can change them.
  So that CA signs nobody who signs in to the API server, and all their certificates can be replaced without it.
  HyperShift splits them, too ([HyperShift](https://github.com/openshift/hypershift/blob/main/docs/content/how-to/pki/control-plane-certificates.md)).
- A CA that another one has signed is accepted wherever that one is trusted, so each is a root.
- A CA that Lodia does not renew is replaced when a person asks: after a leak, when its key is lost, or [once a year](../guides/rotate-yearly.md).
  Its age alone breaks nothing, so these four live for thirty years.
  [GKE](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/credential-rotation) and [AKS](https://learn.microsoft.com/en-us/azure/aks/certificate-rotation) give the CA of a cluster thirty years, too.

## Rejected

- **One CA for servers and clients**, as [kubeadm](https://kubernetes.io/docs/setup/best-practices/certificates/) has it: to replace any identity, every node would need a new CA.
- **The client CA's key in the controller manager**, as [kubeadm](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/phases/controlplane/manifests.go#L357-L360) does it, too: whoever breaks into that pod could sign for as long as the CA lives.
- **A rotation that starts by itself near the end of a CA.**
  A node learns the new cluster CA only when it joins again, so the end of the old one would cut it off all the same.
  GKE has one, but it recreates the nodes itself, which Lodia cannot.
  [EKS](https://docs.aws.amazon.com/eks/latest/userguide/certificate-authority-rotation.html) starts one two years before the end, and its customers bring the new CA to their nodes: here any owner starts one when it suits them.
- **A year for the CAs of the front proxy and etcd**: their keys lie beside the client CA's, so it stops nobody who has read one.

## Consequences

- **The kubelet signer can sign anybody, an administrator too.**
  The API server takes the user and the groups from any certificate that chains to its bundle ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L288-L310)).
  A leaked one signs for nobody once it is out of the bundle, since no other CA stands behind it.
  A rotation with a grace of 0 takes it out at once.
- **The API server's certificate for kubelets comes from the cluster CA on purpose.**
  A kubelet checks it against the only CA that it knows, the one from its join.
- No CA signs what a kubelet serves with, so `serverTLSBootstrap` stays off.
- **Every key is P-256, with no field for another algorithm.**
  NIST disallows all of ECDSA after 2035 ([IR 8547](https://nvlpubs.nist.gov/nistpubs/ir/2026/NIST.IR.8547.pdf), table 2), so P-384 would win no time.
  ML-DSA waits until every party is built with [Go 1.27](https://go.dev/doc/go1.27), and a rotation then brings it.
- Certificates, the kubelet signer and the request CA are renewed at two thirds of their life.
  The other four wait for a person.
- etcd's certificates are renewed together, as Secrets with new names, since etcd-druid restarts no member for new content under an old name ([etcd-druid-behind-a-seam](etcd-druid-behind-a-seam.md)).

## Code

- `internal/controller/pki` — `clusterca.go`, `clientca.go`, `signer.go`, `internalcas.go` and `etcdca.go` say which CA signs what.
  `TestEveryCertificateVerifiesAgainstItsCA` and `TestNoSecretButTheCAKeysAndTheKubeletSignerHoldsACAKey` hold it.
- `internal/operator/operator.go` — how long each lives, held by `TestACALivesThirtyYearsAndALeafOne`.
