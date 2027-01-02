# Lodia runs the Kubernetes minors that upstream maintains

Decided 2026-10-25.

## Decision

- A release of Lodia carries a table of the minors that it runs, with their images, their newest patch and [the end of their support](../reference/versions.md).
  Upstream maintains [three at a time](https://kubernetes.io/releases/), and four for the two months after a new minor.
- A tenant may run any patch of those minors.
  The newest patch is where automatic updates go, and what an upgrade over several minors takes on its way.
- The first release after a minor's end drops it, but can still render it, so that its tenants can upgrade.
  Not built: 1.36 is the first minor for which that is owed ([todo](../../todo.md#releases-and-tooling)).
  1.35, which ends on 2027-02-28, is not in the table, since no stable release of Lodia has run it.
- The management cluster runs Kubernetes 1.36 or newer, with its default feature gates.
- The API module requires `k8s.io/api` of the oldest minor in the table, not of the newest.

## Why

- A minor without security fixes is one that nobody should run, and each costs a column of tests.
- Lodia has to see when the last old pod is gone, for example before the controller manager [follows the API server](upgrade-order.md).
  A Deployment counts the pods that terminate under [a gate](https://github.com/kubernetes/kubernetes/blob/v1.36.0/pkg/features/kube_features.go#L1419-L1422) that is on by default in the management cluster's minors.
- So is [the gate](https://github.com/kubernetes/kubernetes/blob/v1.36.0/pkg/features/kube_features.go#L2045-L2048) by which the dry run at the start refuses a CIDR of `network` that has bits beyond its prefix or is IPv4-mapped.
- Whoever imports the API types brings a `client-go` of their own, and Go builds with [the highest version](https://go.dev/ref/mod#minimal-version-selection) that any module asks for.
  A newer `k8s.io/api` can break an older `client-go`: 0.37 dropped a package that the `client-go` of 0.36 [imports](https://github.com/kubernetes/client-go/blob/v0.36.3/kubernetes/scheme/register.go#L69).

## Rejected

- **More minors than upstream:** more tests, for versions that get no fixes.
- **A forced upgrade at the end of support:** it could come as a setting of the operator, off by default.
  For now Lodia only warns.

## Consequences

- A new minor is a release of Lodia: a row in the table, modules under `test/admissionconfig`, `test/auditpolicy` and `test/schedulerconfig`, and a job in `nightly.yml`, which the tests ask for.
  The tests ask too that the examples of the docs move to it; the one on the front page of lodia.io moves by hand.
  Before that the gates have to pass on it, which nothing asks for: they run on the minor of the node image that the `Makefile` names (`E2E_NODE_IMAGE`).
  The upgrade gates and `workloads_test.go` name their versions themselves, so those move by hand (`grep -rn '"v1\.' test/e2e`).
- The lists of refused flags in `api/v1alpha1/controlplane_types.go` are held against a new minor's flags by hand, too.
- The envtest suites run on the newest minor (`ENVTEST_K8S_VERSION` in the `Makefile`).
  On the oldest one of a management cluster (`ENVTEST_OLDEST_K8S_VERSION`) run the tests of the API, of the dry run at the start and of the create of an etcd's StatefulSet.
  The conformance suite runs on it every night.
  Both variables move by hand.
- Renovate moves the patches, and konnectivity's once a minor's row names a release of the minor's own number.
  CoreDNS moves by hand, since it is kubeadm's pin for the minor.
- The `k8s.io/api` of `api/go.mod` moves by hand too, once its minor leaves the table.
  No test notices if something raises it.
- Whoever changes the table also looks through the `@todo`s that wait for a Kubernetes release.

## Code

- `internal/versions/versions.go` — the table.
- `test/docs/reference_test.go` — the documented table has each minor with its end of support, and every version an example names is of the newest minor; nothing checks the rest of the table.
- `api/go.mod` and `.github/renovate.json5` — the floor of the API module, which Renovate leaves alone.
