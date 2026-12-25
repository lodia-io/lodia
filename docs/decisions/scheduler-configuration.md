# kube-scheduler runs with a configuration file of Lodia's

Decided 2026-12-07.

## Decision

- **Every tenant's kube-scheduler runs with `--config`.**
  Lodia renders the file: it names the kubeconfig, and holds a profile only when the `ControlPlane` asks for one.
- **`spec.scheduler.nodeResourcesFit.scoringStrategy` is all it can ask for:** whether the scheduler fills nodes or spreads pods over them, and by which resources.
  The names are upstream's, and the shape is EKS's ([control plane configuration](https://docs.aws.amazon.com/eks/latest/userguide/control-plane-configuration.html)).
- **What the object says is what runs.**
  The API server writes upstream's defaults into it, and the schema refuses what kube-scheduler would change without a word, such as a weight of 0.
- **The schema is held to kube-scheduler itself:** a test sends each case through the binary of every minor that Lodia runs.
- **`extraArgs` refuses the six flags that kube-scheduler ignores beside a file.**
  Leader election stays in flags, which [apply over the file](https://github.com/kubernetes/kubernetes/blob/v1.37.4/cmd/kube-scheduler/app/options/options.go#L234-L240).

## Why

- Only the file configures a plugin of the scheduler, and the flags that it replaces are deprecated ([deprecated.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-scheduler/app/options/deprecated.go#L44-L49)).
- To pack pods onto fewer nodes, above all where GPUs are scarce, is what a platform asks of the scheduler first.
- A flag that is ignored without a warning is one that a platform sets and sees do nothing.
- The binary loads the file as a tenant's pod does.
  A program of ours that calls its packages would be code to keep alike for every minor.

## Rejected

- **Upstream's Go types for the file:** they write fields that an older minor does not know, and kube-scheduler decodes strictly ([scheme.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/scheme/scheme.go#L32)).
- **`RequestedToCapacityRatio`:** EKS leaves it out, and kube-scheduler 1.35 panics on it when its shape is missing ([fit.go](https://github.com/kubernetes/kubernetes/blob/v1.35.11/pkg/scheduler/framework/plugins/noderesources/fit.go#L85)).
- **A new ConfigMap for each content:** the builder would have to sweep those that no template uses any more.
  The file is replaced in place, and its hash in the pod template rolls the scheduler.
- **Packing the replicas of one workload:** that takes other fields of the scheduler, each to be added when a platform asks for it.
- **`enableProfiling: false`:** the scheduler's NetworkPolicy admits nobody ([control-plane-logs](control-plane-logs.md)).

## Consequences

- A platform cannot set the scheduler's client QPS, burst or content type, nor turn its profiling off.
- The file holds only fields that every minor knows.
  A new field joins it with cases for each of them.
- A new minor needs a module of its own in `test/schedulerconfig/`, and a test fails until it has one.
- The tests run the newest patch of each minor.
  That an older one knows the same fields is assumed.

## Code

- `internal/schedulerconfig` — the file.
- `api/v1alpha1/scheduler_types.go` — the strategy, its defaults and its bounds.
- `internal/controller/workloads/render.go` — `configMaps`, and the mount in `scheduler`.
- `test/api/schedulerconfig_test.go` — the schema against each minor's binary, which `make kube-scheduler` builds.
