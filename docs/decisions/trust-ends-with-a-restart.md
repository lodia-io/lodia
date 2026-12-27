# A certificate that leaves the client bundle loses its trust only with a restart

Decided 2026-12-10.

## Decision

When [the builder](one-controller-builds-a-control-plane.md) takes a certificate that still counts out of `<cp>-client-ca`, three things happen, in this order:

1. The write that takes it out also puts its time on that Secret, as the annotation `lodia.io/client-trust-reduction-time`.
2. The builder copies that time into the API server's pod template, which restarts every replica: at once, [outside the window](upgrades-and-maintenance-windows.md), and also on a tenant that waits for a release.
   It comes later while `CertificatesReady` or, except in [a full etcd](free-a-full-etcd.md), `DatastoreReady` is not True, the tenant is paused, or the waiting release does not run its version.
   Beside that, another owner delays it only by keeping the API server's Deployment or a file that its pods mount.
   A refused write of the Deployment does not delay it: the time then goes into the stored one by itself, unless that is refused, too.
   A write of the Deployment that gets no answer does delay it.
   A refused write of a file does not, unless the pods mount that file and it is missing.
3. Once no older pod is left and five minutes have passed since that time, Tenant writes the bundle into the tenant's copy of it.
   That is `client-ca-file` in the ConfigMap `kube-system/extension-apiserver-authentication`.
   Tenant waits while an edit of `spec` is not taken up, such as one whose file is refused, and the rotation with it.

Tenant then reports that time in `status.addons.clientTrustReductionTime`, and a rotation is `Completed` once it is the one on the Secret.

## Why

- The API server loads a changed bundle by itself, and refuses the next request.
  But it checks a certificate only when a request begins ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L147-L203)), and a `watch` or an `exec` runs on until the replica that serves it stops.
- The tenant's extension API servers learn from that ConfigMap whom to trust.
  kube-apiserver only adds to it, and drops nothing but what has expired ([cluster_authentication_trust_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/controller/clusterauthenticationtrust/cluster_authentication_trust_controller.go#L382-L446)).
  So an old CA would stay trusted there for years, and a replica with the old bundle would put it back.

## Rejected

- **A hash of the bundle in the pod template**, as for other files: the API server would restart for every routine renewal, too.

## Consequences

- **What counts is a root, expired or not, and any other certificate that has not expired.**
  A request CA that was replaced more than a day ago does not count, since nothing that it signed is valid any more.
  So the routine renewal of a kubelet signer or of the request CA restarts nothing.
  The end of a request CA's rotation always counts, and so does a bundle that was lost, since nobody can tell what it held.
- **Each certificate in the bundle is trusted by itself**, a root or not ([dynamic_cafile_content.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_cafile_content.go#L269-L281), [verify.go](https://github.com/golang/go/blob/go1.27.4/src/crypto/x509/verify.go#L742-L791)).
  A kubelet signer that stays there is trusted without its CA.
- Tenant compares that file with the bundle on every pass, so what somebody else adds to it goes with the next one.
- An etcd member that comes back from a snapshot has lost Tenant's writes.
  So Tenant passes at once when the API server has restarted for the restore.
- A policy of the tenant's can refuse the write.
  `AccessReady` then stays true with the reason `Refused`, and the rotation does not complete until a later pass succeeds.

## Code

- `internal/controller/pki/secrets.go` — `reduction`, what counts, held by `trustreduction_test.go`.
- `internal/controller/workloads/workloads.go` — `trustReduction`, the restart, held by `clienttrust_test.go`.
- `internal/controller/tenant/trust.go` — the tenant's ConfigMap, held by `trust_test.go`.
- `internal/controller/pki/rotation.go` — `tenantFollows`, the end of a rotation, held by `rotation_internal_test.go`.
