# By default every container of a control plane has a memory limit, and Go is told of it

Decided 2026-12-02.

## Decision

- **The operator's configuration holds requests and a memory limit for each container,** etcd and its sidecar included (`defaults.resources`), but for `install`, whose figures [are fixed](../reference/configuration.md#memory-and-cpu).
- **Each Go container but etcd's sidecar runs with `GOMEMLIMIT` at nine tenths of its limit, and one that runs etcd at three quarters.**
  The `serve` of [the tunnel](apiserver-proxy.md) takes off it what its sockets may hold, which Go does not see.
  `GOGC` stays at Go's default, 100.
- **A `ControlPlane` and a `DatastoreClass` override by resource name, always a request with its limit.**
  A name that they set replaces both of the default's, and a name that they leave out keeps both.
- **The defaults take no CPU limit.**

## Why

- A tenant drives the memory of its control plane: with a large list, with many objects, or with a large one that is written often.
  Without a limit that memory comes from the node and its neighbours.
  With one, the container that grew is killed, and its status says so.
- Under a limit that Go does not know, it collects at its usual pace and is killed before it tries harder.
  Go's guide advises to leave 5 to 10% of headroom ([gc-guide](https://github.com/golang/website/blob/e233612806dfe73ea942880ee3b985457618aa10/_content/doc/gc-guide.html#L839-L850)).
- etcd [maps its file](https://github.com/etcd-io/bbolt/blob/v1.3.12/bolt_unix.go#L52-L58) into memory, which counts towards the limit and which Go does not see.
  With nine tenths for Go a defragmentation of large objects [kills the member](free-a-full-etcd.md).
- Merged apart, an override's request could exceed a default limit, which the schema cannot see.
  The `ControlPlane` would be admitted and its pods refused.
- Go lowers `GOMAXPROCS` to a CPU limit ([debug.go](https://github.com/golang/go/blob/go1.27.4/src/runtime/debug.go#L58-L64)).

## Rejected

- **`GOMEMLIMIT` for etcd-backup-restore:** etcd-druid copies its environment into the compaction Job, which has no limit and needs gigabytes (`todo.md`).
- **`GOGC=50`:** an idle control plane of Kubernetes 1.37 takes 310 MiB in place of 360, but a node runs out of pods, volumes or CPU requests [before memory](../operate/sizing.md#what-runs-out-first).
  The API server collects twice as often for it.
  Under load it takes a tenth more CPU, and the slowest hundredth of its requests takes a tenth to a fifth longer.
  OpenShift accepts no less than 63 ([targetconfigcontroller.go](https://github.com/openshift/cluster-kube-apiserver-operator/blob/b963b3d37b7563c066ecc223ad6345fb56e60ca4/pkg/operator/targetconfigcontroller/targetconfigcontroller.go#L642-L648)).
- **Defaults merged key by key:** Helm leaves out a key that the values remove ([coalesce.go](https://github.com/helm/helm/blob/v4.3.2/pkg/chart/common/util/coalesce.go#L337-L347)), so the compiled limit would come back.
  An entry replaces the compiled one whole, and the chart renders every entry.

## Consequences

- A tenant that outgrows its limit is killed there and stays down until a higher one reaches it ([steps](../guides/components.md#memory-and-cpu)).
- The limits of what runs beside the API server hold for all tenants, so a platform sets them for its largest.
- etcd-druid's compaction and copy Jobs have no limit, and the `Etcd` cannot give them one (`todo.md`).
- The copy that rehearses a minor step takes the figures of the running `Etcd`.
  Its class may be gone, or hold an edit that still waits.
- A Job that rehearses a restore takes those of etcd and its sidecar, with `GOMEMLIMIT` in each container: nothing copies the environment of the one that runs the sidecar's restore.

## Code

- `internal/operator/config.go` — the defaults, and what they refuse.
  `TestTheChartsValuesAreTheDefaults` holds them to `charts/lodia/values.yaml`.
- `api/v1alpha1/common_types.go` — the merge, held by `TestRequirementsMergeByName`.
- `internal/goruntime` — Go's settings, held by `TestUnderTheDefaultsEveryContainerHasAMemoryLimitAndItsGoRuntime`.
