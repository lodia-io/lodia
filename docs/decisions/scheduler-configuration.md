# kube-scheduler runs with a configuration file of Lodia's

Decided 2026-12-07.
Built; `internal/schedulerconfig`, `internal/controller/workloads/render.go`, `api/v1alpha1/controlplane_types.go` and `api/v1alpha1/scheduler_types.go` hold it, and `test/api/schedulerconfig_test.go` holds it to the kube-scheduler of each minor Lodia runs.

## Decision

- **Every tenant's kube-scheduler runs with `--config`** in place of `--kubeconfig`: a `kubescheduler.config.k8s.io/v1` `KubeSchedulerConfiguration` as JSON, which Workloads writes to `<cp>-scheduler-config` under `scheduler-config.json`.
  The file names the kubeconfig at the path the scheduler's pods mount `<cp>-scheduler-kubeconfig` at, and nothing else but the profile of `spec.scheduler.nodeResourcesFit`, below.
  Without that field kube-scheduler of each minor Lodia runs completes it to the configuration it completed the flags it replaces to, `LeastAllocated` on `cpu` and `memory`, the client's defaults and profiling on among it, which a test holds, and a `ControlPlane` that does not name a strategy renders the file it rendered before the field existed, so none of its scheduler rolls.
- **`spec.scheduler.nodeResourcesFit.scoringStrategy` is how the scheduler scores nodes.**
  It gives the profile `default-scheduler`, the one of the pods that name no scheduler, the arguments of its `NodeResourcesFit` plugin: `type`, `LeastAllocated` or `MostAllocated`, and `resources`, one to 32 entries keyed by `name`, each with a `weight` of 1 to 100.
  The field names are upstream's ([types_pluginargs.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/kube-scheduler/config/v1/types_pluginargs.go#L143-L148), [#L196-L219](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/kube-scheduler/config/v1/types_pluginargs.go#L196-L219)); the shape is EKS's, which gives `resources` the default `cpu: 1` and `memory: 1` and weights of 1 to 100 ([control plane configuration](https://docs.aws.amazon.com/eks/latest/userguide/control-plane-configuration.html), read 2026-12-08).
  The file has a profile only when the field is set, and kube-scheduler runs its own default without one.
- **What the object says is what runs.**
  The API server writes upstream's defaults into the object, `cpu` and `memory` for `resources` and 1 for a weight, as kube-scheduler fills them in ([defaults.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/v1/defaults.go#L231-L247)), so the file never leans on a default of kube-scheduler's.
  The schema refuses what kube-scheduler would replace without saying: a weight of 0, which it turns into 1, and an empty `resources`, which it turns into `cpu` and `memory`.
  It refuses by bounds of Lodia's own what kube-scheduler loads and no pod could use: a name that is no qualified name, since kube-scheduler checks no name ([validation_pluginargs.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/validation/validation_pluginargs.go#L213-L222)) while a pod can request only a qualified one ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/validation/validation.go#L7853-L7886)) and an extended resource that no pod requests weighs nothing for that pod ([resource_allocation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/framework/plugins/noderesources/resource_allocation.go#L176-L191)), a name twice, and a thirty-third entry.
  A name is at most 317 characters, the longest a qualified name can be: a prefix of 253, a slash and a name of 63 ([kube.go](https://github.com/kubernetes/apimachinery/blob/v0.37.3/pkg/api/validate/content/kube.go#L43-L72)), which also keeps the schema's CEL rule inside its cost budget.
- **`RequestedToCapacityRatio` is left out**, with its shape.
  Without the shape kube-scheduler v1.35.11 panics and exits 2, where v1.36 and v1.37 refuse the file ([validation_pluginargs.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/validation/validation_pluginargs.go#L322-L325)); the schema's `type` admits the other two.
- **A change of the strategy rolls the scheduler alone**, through its restart hash below, as a change of its `extraArgs` does: the API server's and the controller manager's hashes keep their values.
- **A test holds the schema to kube-scheduler of each minor.**
  Each case goes through the CRD by a dry-run create and, rendered by `internal/schedulerconfig`, through every minor's binary: a case the schema admits loads at every minor under `default-scheduler` with the strategy the object holds, and one it refuses is refused by every minor at the field the case is about, or is one of the six refusals of Lodia's own, which the test counts: a weight of 0, an empty `resources`, a name that is no qualified name, a name twice, a thirty-third entry, and `RequestedToCapacityRatio`.
- **A second test runs the file against an API server.**
  kube-scheduler of the minor the suite's API server serves runs with the file `internal/schedulerconfig` renders, and places two pods of no workload that ask the same share of each resource: under `MostAllocated` the second lands on the first's node, and under `LeastAllocated` and under no strategy on the other.
  It waits on the pods' events with a deadline, stops its kube-scheduler and removes its nodes, pods and namespace; it runs at one minor, since a kube-scheduler newer than its API server is outside upstream's version skew ([version skew policy](https://kubernetes.io/releases/version-skew-policy/#kube-controller-manager-kube-scheduler-and-cloud-controller-manager)).
- **The leader election flags stay flags**: kube-scheduler applies them over a file ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-scheduler/app/options/options.go#L234-L241)), which a test holds at every minor, and Health reads the Lease they name where `internal/contract` puts it.
- **`scheduler.extraArgs` refuses the six flags kube-scheduler ignores beside a file**: `kubeconfig`, `profiling`, `contention-profiling`, `kube-api-qps`, `kube-api-burst` and `kube-api-content-type`, which only `ApplyDeprecated` reads, and it runs only without a file ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-scheduler/app/options/options.go#L225-L232), [deprecated.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-scheduler/app/options/deprecated.go#L44-L49)).
  `config` is among the flags Lodia sets.
  A test holds at each minor that each of the six leaves the completed configuration as it is and that a leader election flag changes it.
- **The file says nothing of profiling**, so the scheduler keeps it on, as [control-plane-logs](control-plane-logs.md) has it: its NetworkPolicy admits no ingress, so no tenant reaches its port.
- **The file is marshalled from types of `internal/schedulerconfig`'s own**, which hold what Lodia writes and nothing else: kube-scheduler decodes the file strictly ([scheme.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/scheme/scheme.go#L32)), and upstream's types write every field of their newest minor, `Plugins` each of its extension points, empty or not ([types.go](https://github.com/kubernetes/kube-scheduler/blob/v0.37.3/config/v1/types.go#L179-L245)), which an older minor does not know.
- **kube-scheduler's own binary is the test's oracle**, at the table's patch of each minor Lodia runs: `test/schedulerconfig/<minor>` is a module holding a `go.mod` and its `go.sum` alone, which requires `k8s.io/kubernetes` at that patch and replaces each staging module `k8s.io/kubernetes`'s own `go.mod` replaces, at the same patch, and nothing else.
  `make kube-scheduler` builds each from its source into `work/kube-scheduler`, unless a binary is there whose build info names every module at the version its module's `go.mod` gives it, each in a build cache and a module cache of its own that it then deletes; `make test` hands the directory to the tests in `LODIA_KUBE_SCHEDULER_DIR`, and a test without it fails with the command to run.
  The test loads the file through each binary offline, with `--write-config-to` and a kubeconfig whose server is a closed port.
- **Each component's restart hash covers the ConfigMaps its own pods mount**, in the order Workloads writes them, and its restart-only Secrets: the scheduler's template carries the hash of its file, so a change of the file rolls the scheduler alone, and the API server's and the controller manager's hashes read what they read before.
- **A held pass that creates a missing scheduler Deployment hashes the stored file**, which its pods mount and which a held pass does not write, so that the grant's write of the spec's rolls them, as for the audit policy ([audit](audit.md)).
- **A pass while `status.components.apiServer.version` is a version Lodia does not run leaves a stored file as it is**, neither writing it nor trying it by dry run, and creates a missing one.
  Such a pass leaves the scheduler's Deployment where it is ([upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md)), so the scheduler that would read a changed file at its next restart runs a version no test loads the file at, and a refused dry run of a write the grant never makes would hold the grant for nothing.
  A file another owner keeps counts as missing and holds the pass, as any object another owner keeps does.

## Why

- A file is the one way to configure what kube-scheduler has no flag for, and the flags it replaces are deprecated, each saying so in its help ([deprecated.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kube-scheduler/app/options/deprecated.go#L44-L49)).
- A flag kube-scheduler ignores is one a platform would set and see do nothing, without a warning; the schema says so at once instead.
- The oracle is kube-scheduler's own binary, which loads the file as a tenant's pod does, and not a program of Lodia's that calls its packages, as `test/auditpolicy/<minor>` calls kube-apiserver's loader: no code of Lodia's has to stay the same in three modules.
  It is built by the repository's toolchain from source, so it runs on every platform `make verify` runs on.
- The oracle is each minor's newest patch, the table's, so that a patch reaches the table only with the tests run on it; the file's types, their defaults and their validation are the same at the first and the newest patch of each minor.
- Packing pods onto fewer nodes, by a resource that is scarce or dear, is what a platform asks of the scheduler's scoring first, and `MostAllocated` does it: EKS names GPUs weighted above `cpu` and `memory` as the case ([control plane configuration](https://docs.aws.amazon.com/eks/latest/userguide/control-plane-configuration.html), read 2026-12-08).
  What the strategy packs and what it leaves, at the sizes measured, is in [Operations](../operations.md#packing-pods-by-a-scarce-resource).
- The types copy only `type` of upstream's strategy and `name` and `weight` of its resources, so no test compares their paths with every minor's, as the audit policy's drift test does with its whole copy: a field a minor renames or drops fails the differential test, since every minor decodes the file strictly.

## Rejected

- **Upstream's types for the file**: a file three minors read holds only the fields all three know.
- **The binaries built inside the test through the shared caches**, as the audit policy's programs are: three minors of Kubernetes would compile on every run of `verify`, or their build cache would join the one every CI job restores.
  CI keeps `work/kube-scheduler` in a cache of its own, keyed by the runner and the modules, saved in a step before `make verify`, since `actions/cache` saves at the job's end only when every step passed ([action.yml](https://github.com/actions/cache/blob/v6.1.0/action.yml#L40-L44)).
- **A file under a name made of its content**: a replica of the old template that restarts in the middle of a roll would keep the old file, and Workloads would need a sweep of the names no template uses any more.
  The file is replaced in place and the template carries its hash, as for the audit policy, so such a replica only reads the new file early.
- **The leader election in the file**: the flags apply over it, and moving them changes nothing a tenant sees.
- **`enableProfiling: false` in the file**, as kube-apiserver runs with `--profiling=false`: no tenant reaches the scheduler's port.
- **A typed field for the scheduler's client**: no tenant's pods wait on the scheduler's client today; it is a small change when one does.
- **A switch that packs one workload's own replicas**: this decision adds none.
  On three and ten nodes `MostAllocated` left one workload's replicas where they land without it, and what stacked them in those runs lies outside the shape decided here, `NodeResourcesFit`'s score weight at 10, partly at 5, and no default spreading at weight 1 ([operations](../operations.md#packing-pods-by-a-scarce-resource)); each is a field of its own, to be built when a platform asks for it.
- **Turning `NodeResourcesBalancedAllocation` off**: at weight 1, where it was measured, on two nodes, it moved nothing at any minor.
- **A placement test on kind**: the same proof runs against the suite's API server in seconds.
- **The placement test at every minor**, each with an API server of its own: the differential test holds the file at every minor, and the placement measured with `MostAllocated` was alike at the three.

## Consequences

- A platform can no longer set the scheduler's client QPS, burst or content type, nor turn its profiling off, which `profiling=false` in `extraArgs` did.
- Every held pass reads `<cp>-scheduler-config` past the cache, since the cache holds no ConfigMap's data: reading it only when the cache holds no scheduler Deployment would decide on one read of the cache and create on another, and a Deployment deleted between the two would be created with the spec's hash over the stored file.
- A new minor in `internal/versions` needs its module in `test/schedulerconfig/`, as in `test/auditpolicy/`, and the guard fails until it has one; Renovate moves each module's patch together with the table's and leaves its minor alone.
- The placement test is the one test of `test/api` that creates Nodes and Pods: it brings its own and removes them, and it runs the oracle of the API server's minor alone.
- A tenant that runs an older patch of a minor than the table's is held by the file being made of fields that every patch of `kubescheduler.config.k8s.io/v1` decodes, not by a test run on it.

## Code

- `internal/schedulerconfig` — the file and its test.
- `api/v1alpha1/scheduler_types.go` — the strategy's types, bounds and defaults; `test/api/validation_test.go` holds each bound and the defaults the API server writes.
- `test/api/schedulerconfig_test.go` — also the differential test of the strategy and the placement test; `internal/controller/workloads/render_internal_test.go` and `schedulerconfig_test.go` — the file without a strategy as it was, and a change of the strategy rolling the scheduler alone.
- `internal/controller/workloads/render.go` — `configMaps`, `mountedBy` and `scheduler`; `workloads.go` — `restartHashes`, `storedFiles` and `withoutStoredSchedulerFile`; `render_internal_test.go` and the goldens, `authentication_internal_test.go`, `schedulerconfig_test.go` and `revision_test.go` hold them.
- `api/v1alpha1/controlplane_types.go` — the rules of `scheduler.extraArgs`; `test/api/validation_test.go` holds each flag.
- `test/schedulerconfig/<minor>` — the modules; `test/schedulerbinary` and `internal/schedulerbinary` — the build and the check of a binary against its module; `test/api/schedulerconfig_test.go` — the guard of the modules, each binary against its module, and the file and the six flags at each minor.
