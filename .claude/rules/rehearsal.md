---
paths:
  - "internal/controller/workloads/rehearsal*.go"
---

# The rehearsal of a minor step

- The copy is `rendering.apiServer()` with the changes of the [decision](../../docs/decisions/rehearse-a-minor-step.md) alone, never a render of its own, so that every change to the API server's render reaches it.
- The copy carries no label anything selects but its own NetworkPolicy and the Datastore controller's etcd NetworkPolicy, has no Service, no route and no gate, and its NetworkPolicy admits the operator's namespace to the API server's port alone and lets the copy dial the DNS ports over UDP and the etcd members' client port alone, never the DNS ports over TCP, public networks or `network.apiServerEgress`: the copy's verdict quotes its log, where kube-apiserver writes raw the answer of a JWT issuer it reaches over TCP.
- The sweep reads the copy and the tenant through `internal/tenantclient`, and decodes every answer with `internal/jsonscan`, each array counted (`tenant-reads.md`).
