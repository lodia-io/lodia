---
paths:
  - "internal/**"
  - "cmd/**"
  - "api/**"
  - "test/fleet/**"
---

# A tenant's etcd

- What the programs of an etcd pod and the operator tell each other is in `internal/etcdpage`: the ports, the page of a start, the word on a pod.
  The objects, the readers of a stored StatefulSet, the records on it and the clients of a member are in `internal/etcd`, and the names of objects and hosts in `internal/contract`.
  A controller calls these, and spells out no port, flag, label or annotation of etcd's and no part of its template ([decision](../../docs/decisions/lodia-runs-etcd-itself.md)).
- The builder applies the StatefulSet, and names neither `replicas` nor an annotation of the members' controller there.
  That one writes by a patch that names the version it has read, puts a step on record before it takes it, and reads live right before it deletes a pod or tells one to go.
- A record that cannot be read is an error that names its key, and never stands for no record.
- Whoever asks a member takes the connection from `internal/etcd`, and the builder asks none: it goes by the records.
- What `lodia-etcd` links is part of its image, and another image restarts every etcd: a package comes into `internal/etcd/helper` or `internal/etcdpage` only where that is worth it.
- A test that writes what the StatefulSet controller, the kubelet or the members' controller writes calls `internal/etcd/etcdtest`; the fleet test alone answers the helper's page and etcd itself.
- A test of Lodia's calls to a tenant's etcd starts it with `internal/testetcd`, etcd's release binary at `versions.EtcdVersion`.
  A test that reads the etcd behind envtest's own API server (`internal/controller/workloads/rehearsal_test.go`, `test/restorekeys`) uses that one.
