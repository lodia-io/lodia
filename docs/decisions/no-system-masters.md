# No certificate that Lodia stores is in `system:masters`

Decided 2026-10-30.

## Decision

- A [`KubeconfigRequest`](short-lived-kubeconfigs.md) for `ClusterAdmin` gets the group `lodia:cluster-admins`, which an ordinary ClusterRoleBinding ties to `cluster-admin`.
  Lodia itself is the user `lodia:operator`, bound the same way.
- The API server shows the kubelets a certificate of the group `lodia:kubelet-api-admins`, bound to the built-in role `system:kubelet-api-admin`.
- Tenant looks at these three bindings in every pass, before the addons, and applies one that differs, as `lodia:operator`.
  Where that is forbidden, the first time or after somebody has deleted its binding, Tenant makes a certificate in `system:masters` for ten minutes and never stores it.

## Why

- The API server asks no RBAC for `system:masters`, so nobody can limit such a certificate.
  kubeadm took its own `admin.conf` out of that group ([certificate best practices](https://kubernetes.io/docs/setup/best-practices/certificates/)).

## Consequences

- **The bindings have a condition of their own, `AccessReady`, and must stay out of `CertificatesReady`.**
  The API server does not start before `CertificatesReady`, and the bindings need a running API server.
- **The bindings stay out of [the inventory](tenant-resources-by-inventory.md), and the prune never deletes them.**
  The inventory is written with the rights that they give, and the tenant's administrator can edit it.

## Code

- `internal/controller/tenant/access.go` — the three bindings and the certificate for the start, held by `access_test.go` and `bind_test.go`.
