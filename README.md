# Lodia

**The hosted control plane for nodes you do not own, run by a team too small to watch a fleet.**

Lodia is an open-source operator for hosted Kubernetes control planes.
It runs each cluster's API server, controller manager, scheduler and etcd as pods on one management cluster, from one `ControlPlane` object, and worker nodes anywhere join with `kubeadm`.
Lodia keeps each control plane running, certified and up to date.

**[Documentation](https://docs.lodia.io/)** · [Get started](https://docs.lodia.io/getting-started/) · [Releases](https://github.com/lodia-io/lodia/releases)

```sh
helm install lodia oci://ghcr.io/lodia-io/charts/lodia --version 0.1.0-alpha.8 -n lodia-system --create-namespace
```

[Install Lodia](https://docs.lodia.io/install/) says what the management cluster needs first.

A cluster is then one object:

```yaml
apiVersion: lodia.io/v1alpha1
kind: ControlPlane
metadata:
  name: demo
  namespace: demo
spec:
  version: v1.38.0
  endpoint:
    nodePort: {}
  networking:
    serviceCIDRs: [10.96.0.0/16]
    podCIDRs: [10.244.0.0/16]
```

[Get started](https://docs.lodia.io/getting-started/) runs this one on kind in a few minutes.

Lodia is alpha: every release so far is a pre-release, and its API may change between two of them.
The [roadmap](docs/roadmap.md) says what is ready.

Kamaji, HyperShift, k0smotron and others host control planes too: [Lodia and other hosted control planes](docs/analysis.md) says how they differ and which one fits.

## Measured

Each by its test, on every pull request or every night:

- A minor upgrade loses no API request ([G1](test/e2e/README.md#what-each-run-proves)).
  It is tried on a copy of the cluster first, and stops there if the new version refuses something.
- When every node of a cluster of two or more is cut off for 10 minutes, no pod is evicted ([G4](test/e2e/README.md#what-each-run-proves)).
- A new release of Lodia reaches a cluster only in its maintenance window, or with an edit by its owner ([G5](test/e2e/README.md#what-each-run-proves)).
- An idle control plane with its etcd takes about 60 millicores and 330 MiB ([sizing](docs/operate/sizing.md), from [the conformance run](test/e2e/README.md#what-each-run-proves)).
- One operator brings 300 synthetic clusters to `Ready` every night (`make fleet`); once, on a larger machine, it brought 1,000 there in under 5 minutes.

## In this repository

- [`docs/`](docs/README.md) — the documentation, published at docs.lodia.io.
- [`docs/decisions/`](docs/decisions/README.md) — why Lodia is built the way it is.
- [`charts/lodia`](charts/lodia) — the Helm chart.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — building, testing and releasing.
- [`CLAUDE.md`](CLAUDE.md) — how to work on the repository.
- [`todo.md`](todo.md) — what waits on a condition: a release, an upstream fix, a need.

A [Cluster API provider](https://github.com/lodia-io/cluster-api-provider-lodia) lives in a repository of its own.

Licensed under the [Apache License 2.0](LICENSE).
