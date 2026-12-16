---
paths:
  - "internal/rehearsal/**"
  - "internal/controller/datastore/cycle*.go"
  - "internal/controller/datastore/backup*.go"
  - "internal/etcddruid/saved*.go"
---

# The rehearsal of a restore

- A false *failed* alerts a person over a good backup: whatever outside the copy could explain what `check` saw ends with 1, which is *none*, and only the copy's own fault with 3 ([decision](../../docs/decisions/rehearse-a-restore.md)).
- A `ControlPlane`'s rehearsal puts one key into its live etcd, `contract.RehearsalMarkKey`, in one transaction (a `Backup` has its seal), and nothing is ever deleted there: `check` only reads it, and `--live` never goes with `--restore-cleanup`.
- The annotations of a Job are the memory of a rehearsal, and its answer is written once: no status field, no field of the reconciler.
  Beside them counts only the live `BackupReady`, which holds a failure whose Job is gone and the time since when an answer is awaited.
- A suspended Job is replaced once the pod that a pass would render differs: by the hash of the template as Lodia rendered it, without the sampled size, never by the stored fields, which the API server and webhooks change.
- A time that a Lease holds is the node's clock: `Expected` says when the mark is saved, never the Lease's time.
  The Leases' holders only put a rehearsal off, an hour at most, while both are below the mark's revision: one that is higher proves nothing.
- A message of `BackupReady` holds no time that moves with a snapshot, and a pass that changes nothing sends no apply: a healthy cluster writes no status between two rehearsals.
- Both reconcilers share one `Places`, and each Job that it resumed has to be judged soon, in every pass, ready or not.
