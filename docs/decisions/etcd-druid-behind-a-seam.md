# Only `internal/etcddruid` knows etcd-druid

Decided 2026-11-21.

## Decision

- **One package names etcd-druid in production code:** its types, labels, annotations, ports, tasks and Leases.
  The controllers hold one `*etcddruid.Engine` and get values of Lodia's own back.
- **Each call takes the reader, the client and the clock of its caller,** so that a read stays cached or live as the caller chose.
- **PKI is bound to etcd-druid by names alone.**
  Its certificates carry the names of etcd-druid's Services, and a new generation is a Secret of a new name, since etcd-druid rolls the members only for one.
- **What Lodia relies on in etcd-druid and its sidecar is written down,** with what checks it: [etcd-druid-assumptions](etcd-druid-assumptions.md).

## Why

- Lodia rests on what etcd-druid's reconciler does, not only on its API: when a run ID changes, when an annotation goes.
  Each of these is a line of its source at one version, and its API is `v1alpha1` alone.
  A release that moves one then changes one package and one list.
- It is the first step both of staying with etcd-druid and of running etcd without it ([dedicated-etcd-by-default](dedicated-etcd-by-default.md)).

## Rejected

- **An interface now:** there is one engine.
  The interface comes with the second, as a second package with the same methods.
- **An engine with clients and a clock of its own:** a test that intercepts a reconciler's client, or moves its clock, would miss the engine's calls.
- **depguard for the rule:** `.golangci.yml` is the same in every Segla repository, so a test holds it.

## Consequences

- The messages of conditions still name `Etcd`, `EtcdOpsTask` and `EtcdCopyBackupsTask`: those are the objects that a person finds in the namespace.
- The RBAC markers for etcd-druid's kinds stay with the controllers, because `make generate` writes each ClusterRole from the controller's own package.
- A test that runs no etcd-druid writes what it would write through `internal/etcddruid/druidtest`, but the fleet test, which has a stand-in of its own.
  Such a test pins Lodia's reading of etcd-druid, not etcd-druid.

## Code

- `internal/etcddruid` — the engine.
- `internal/etcddruid/seam_test.go` — fails on an import of etcd-druid anywhere else but in tests.
- `internal/etcddruid/versions_test.go` — one version in `go.mod`, the chart, its lock and its values.
