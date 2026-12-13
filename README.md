# Lodia

**The hosted control plane for nodes you do not own, run by a team too small to watch a fleet.**

Lodia runs Kubernetes control planes as pods on one management cluster, and worker nodes anywhere join them with `kubeadm`.
You describe a cluster in one object, a `ControlPlane`.
Lodia gives it an API server, a controller manager, a scheduler and an etcd of its own, and keeps them running, certified and up to date.

**[Documentation](https://docs.lodia.io/)** · [Get started](https://docs.lodia.io/getting-started/) · [Releases](https://github.com/lodia-io/lodia/releases)

```sh
helm install lodia oci://ghcr.io/lodia-io/charts/lodia --version 0.1.0-alpha.3 -n lodia-system --create-namespace
```

[Install Lodia](https://docs.lodia.io/install/) says what the management cluster needs first.

Lodia is alpha: every release so far is a pre-release, and its API may change between two of them.
The [roadmap](docs/roadmap.md) says what is ready.

## Measured

Each by its test, on every pull request or every night:

- A minor upgrade loses no API request ([G1](test/e2e/README.md#gate-g1-a-minor-upgrade)).
  It is tried on a copy of the cluster first, and stops there if the new version refuses something.
- When every node is cut off for 10 minutes, no pod is evicted ([G4](test/e2e/README.md#nightly-gate-g4-nodes-cut-off-from-the-gateway)).
- A new release of Lodia reaches a cluster only in its maintenance window ([G5](test/e2e/README.md#gate-g5-an-operator-upgrade-in-windows)).
- An idle control plane with its etcd takes about 60 millicores and 400 MiB ([the conformance run](test/e2e/README.md#nightly-conformance-and-the-idle-control-plane)).
- One operator brings 1,000 synthetic clusters to `Ready` within 5 minutes; every night it runs 300 (`make fleet`).

## In this repository

- [`docs/`](docs/README.md) — the documentation, published at docs.lodia.io.
- [`docs/decisions/`](docs/decisions/README.md) — why Lodia is built the way it is.
- [`charts/lodia`](charts/lodia) — the Helm chart.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — building, testing and releasing.
- [`CLAUDE.md`](CLAUDE.md) — how to work on the repository.
- [`todo.md`](todo.md) — what waits on a condition: a release, an upstream fix, a need.

A [Cluster API provider](https://github.com/lodia-io/cluster-api-provider-lodia) lives in a repository of its own.

Licensed under the [Apache License 2.0](LICENSE).
