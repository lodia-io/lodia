# Lodia's metrics are part of its API

Decided 2026-10-26.

## Decision

- **A metric is a contract like a field of `status`:** its name, its labels and their values, its unit and its meaning.
  Its name is `lodia_<object>_<what>` with the unit last, and a tenant's carries the labels `namespace` and `controlplane`.
  A label holds a constant of `api/v1alpha1` or an object's name, UID or version, never an error or a value that a tenant gave.
- **A metric changes as the API does** ([check 11](../review-checklist.md)).
  Until the first real user's tenant it changes in place.
  After that a new name comes beside the old one, which stays for one minor.
  Once `v1alpha1` is frozen, metrics are only added.
  Of controller-runtime's metrics Lodia promises the values of the label `controller` alone, so a new name for a controller is such a change, too.
- **One collector builds them from the operator's cache at every scrape, in the leader alone.**
- **etcd is sampled, not scraped:** once a minute Lodia asks each member for its sizes and its leader, and whether it is full, which [`DatastoreReady` says](free-a-full-etcd.md).
- **Every change of a condition's status or reason is one event, and one line of Lodia's log.**
  Past a hundred of them in one second, the logger writes only every hundredth ([zap.go](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/log/zap/zap.go#L203-L208)).
  A failure is always a `Warning`.
  A refusal or a loss is one only where something had worked until then, since a tenant that comes up passes from one to the next.

## Why

- Platforms build rules and dashboards of their own on these names, and a rename breaks them without an error.
- An event is gone after an hour ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controlplane/apiserver/options/options.go#L129)), and what Lodia did to a cluster is asked later.
- What is built at the scrape cannot drift from `status`, and a new leader has it at once.
  Only what is in the leader's memory starts anew: etcd's samples, the counts of silent nodes, the failed probes, and the lag of the node checks and of the cache.
- etcd serves its metrics behind a client certificate ([etcdconfig.go](https://github.com/gardener/etcd-druid/blob/v0.40.1/internal/component/configmap/etcdconfig.go#L136-L146)), and one that may scrape may also read every key.
  The backup sidecar serves its own beside the calls that start snapshots ([httpAPI.go](https://github.com/gardener/etcd-backup-restore/blob/v0.46.0/pkg/server/httpAPI.go#L137-L144)).
  So a platform that wants them [opens them itself](../operate/monitor.md#etcds-own-metrics).

## Rejected

- **The tenant as a label on controller-runtime's metrics:** a histogram of 40 buckets for each controller is some 400 series a tenant.
  All of Lodia's own are about a hundred.
- **Metrics from both replicas:** every series twice, and the standby has none of what the leader remembers.
- **kube-state-metrics' custom resource state:** it is frozen and to be deprecated ([its docs](https://github.com/kubernetes/kube-state-metrics/blob/v2.20.0/docs/metrics/extend/customresourcestate-metrics.md#L3-L4)), and the platform configures it, not Lodia's chart.
- **The size of etcd and its last backup in `status`:** they change all the time, and each write of `status` is a request that wakes the builder.
- **Metrics of a `Backup` or a `KubeconfigRequest`:** whoever creates one waits for its `Ready`.

## Consequences

- The chart's ServiceMonitor, alerts and dashboards are off by default, and their templates do not ask whether the cluster knows the kinds.
  `helm template` knows only the built-in ones ([install.go](https://github.com/helm/helm/blob/v4.3.1/pkg/action/install.go#L340-L348)), so a check would leave them out without a word.

## Code

- `internal/metrics` — the collector, and in `testdata/metrics.prom` every series that it serves.
- `internal/controller/datastore/sample.go` — the samples of etcd.
- `internal/statuswrite`, and `WarningReasons` in `api/v1alpha1/conditions.go` — the events and their lines.
- `charts/lodia/files/rules`, `charts/lodia/files/dashboards` — what the chart reads from the metrics, held by `test/rules` and `test/monitoring`.
