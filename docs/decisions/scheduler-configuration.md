# kube-scheduler runs with a configuration file of Lodia's

Decided 2026-12-07.
Built; `internal/schedulerconfig`, `internal/controller/workloads/render.go` and `api/v1alpha1/controlplane_types.go` hold it, and `test/api/schedulerconfig_test.go` holds it to the kube-scheduler of each minor Lodia runs.

## Decision

- **Every tenant's kube-scheduler runs with `--config`** in place of `--kubeconfig`: a `kubescheduler.config.k8s.io/v1` `KubeSchedulerConfiguration` as JSON, which Workloads writes to `<cp>-scheduler-config` under `scheduler-config.json`.
  The file names the kubeconfig at the path the scheduler's pods mount `<cp>-scheduler-kubeconfig` at, and nothing else.
  kube-scheduler of each minor Lodia runs completes it to the configuration it completed the flags it replaces to, `LeastAllocated` on `cpu` and `memory`, the client's defaults and profiling on among it, which a test holds.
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

## Rejected

- **Upstream's types for the file**: a file three minors read holds only the fields all three know.
- **The binaries built inside the test through the shared caches**, as the audit policy's programs are: three minors of Kubernetes would compile on every run of `verify`, or their build cache would join the one every CI job restores.
  CI keeps `work/kube-scheduler` in a cache of its own, keyed by the runner and the modules, saved in a step before `make verify`, since `actions/cache` saves at the job's end only when every step passed ([action.yml](https://github.com/actions/cache/blob/v6.1.0/action.yml#L40-L44)).
- **A file under a name made of its content**: a replica of the old template that restarts in the middle of a roll would keep the old file, and Workloads would need a sweep of the names no template uses any more.
  The file is replaced in place and the template carries its hash, as for the audit policy, so such a replica only reads the new file early.
- **The leader election in the file**: the flags apply over it, and moving them changes nothing a tenant sees.
- **`enableProfiling: false` in the file**, as kube-apiserver runs with `--profiling=false`: no tenant reaches the scheduler's port.
- **A typed field for the scheduler's client**: no tenant's pods wait on the scheduler's client today; it is a small change when one does.

## Consequences

- A platform can no longer set the scheduler's client QPS, burst or content type, nor turn its profiling off, which `profiling=false` in `extraArgs` did.
- Every held pass reads `<cp>-scheduler-config` past the cache, since the cache holds no ConfigMap's data: reading it only when the cache holds no scheduler Deployment would decide on one read of the cache and create on another, and a Deployment deleted between the two would be created with the spec's hash over the stored file.
- A new minor in `internal/versions` needs its module in `test/schedulerconfig/`, as in `test/auditpolicy/`, and the guard fails until it has one; Renovate moves each module's patch together with the table's and leaves its minor alone.

## Code

- `internal/schedulerconfig` — the file and its test.
- `internal/controller/workloads/render.go` — `configMaps`, `mountedBy` and `scheduler`; `workloads.go` — `restartHashes`, `storedFiles` and `withoutStoredSchedulerFile`; `render_internal_test.go` and the goldens, `authentication_internal_test.go`, `schedulerconfig_test.go` and `revision_test.go` hold them.
- `api/v1alpha1/controlplane_types.go` — the rules of `scheduler.extraArgs`; `test/api/validation_test.go` holds each flag.
- `test/schedulerconfig/<minor>` — the modules; `test/schedulerbinary` and `internal/schedulerbinary` — the build and the check of a binary against its module; `test/api/schedulerconfig_test.go` — the guard of the modules, each binary against its module, and the file and the six flags at each minor.
