---
paths:
  - "internal/**"
  - "cmd/**"
  - "api/**"
---

# etcd-druid

- Only `internal/etcddruid` names etcd-druid in production code: its types, annotations, labels, ports, task kinds, Lease names, StatefulSet and source lines; a controller calls the engine and gets Lodia's values back, and depguard, in `.golangci.yml`, refuses an import elsewhere ([decision](../../docs/decisions/etcd-druid-behind-a-seam.md)).
  PKI is bound to etcd-druid by shape alone: its etcd certificates carry the names of etcd-druid's Services and `<etcd>-local`, and each generation is a Secret of a new name, since etcd-druid rolls the members only for one (`internal/controller/pki/etcdca.go`, [its rows](../../docs/decisions/etcd-druid-assumptions.md)).
- A test that writes what etcd-druid writes calls `internal/etcddruid/druidtest`, but for the fleet test, which has a stand-in of its own (`druid` in `test/fleet/platform_test.go`), and a new assumption about etcd-druid gets a row in [the list](../../docs/decisions/etcd-druid-assumptions.md).
- A test of Lodia's calls to a tenant's etcd starts it with `internal/testetcd`, etcd's release binary at `versions.EtcdVersion`, and never an embedded etcd: only `internal/etcd/helper` links etcd's server, as depguard in `.golangci.yml` and a test in `hack/releasecheck` hold.
  A test that reads the etcd behind envtest's own API server (`internal/controller/workloads/rehearsal_test.go`, `test/restorekeys`) uses that one.
