# No certificate that Lodia stores is in `system:masters`

Decided 2026-10-30.

## Decision

- The admin kubeconfig is in the group `lodia:cluster-admins`, which an ordinary ClusterRoleBinding ties to `cluster-admin`.
  Lodia itself is the user `lodia:operator`, bound the same way.
- The API server shows the kubelets a certificate of the group `lodia:kubelet-api-admins`, bound to the built-in role `system:kubelet-api-admin`.
- PKI applies these three bindings on every pass, as `lodia:operator`.
  Where that is forbidden, the first time or after somebody has deleted its binding, PKI makes a certificate in `system:masters` for ten minutes and never stores it.

## Why

- The API server asks no RBAC for `system:masters`, so nobody can limit such a certificate.
  kubeadm took its own `admin.conf` out of that group ([certificate best practices](https://kubernetes.io/docs/setup/best-practices/certificates/)).
- There has to be a standing kubeconfig, since automation, such as Argo CD, needs one that it can store.
  People get [one that expires](short-lived-kubeconfigs.md).

## Consequences

- Deleting the admins' binding disarms a leaked admin kubeconfig only until the next pass, since PKI puts it back.
  A [rotation](../guides/rotate-credentials.md) of the client CA ends every copy.
- **The bindings have a condition of their own, `AccessReady`, and must stay out of `CertificatesReady`.**
  The API server does not start before `CertificatesReady`, and the bindings need a running API server.
- The viewers' binding is Tenant's and not PKI's: it needs no such start, and Tenant already prunes what it applies.

## Code

- `internal/controller/pki/access.go` — the three bindings and the certificate for the start.
  `TestATenantAPIServerStartedFromTheCertificates` and `bind_test.go` hold them.
