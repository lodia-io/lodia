---
paths:
  - "internal/rehearsal/**"
  - "internal/controller/datastore/cycle*.go"
  - "internal/controller/datastore/backup*.go"
  - "internal/etcddruid/saved*.go"
---

# The rehearsal of a restore

- A false *failed* alerts a person over a good backup: whatever outside the copy could explain what `check` saw ends with 1, which is *none*, and only the copy's own fault with 3 ([decision](../../docs/decisions/rehearse-a-restore.md)).
- Into a tenant's live etcd goes one key, `contract.RehearsalMarkKey`, in one transaction, and nothing is ever deleted there: `check` only reads it, and `--live` never goes with `--restore-cleanup`.
- The annotations of a Job are the whole memory of a cycle, and its answer is written once: no status field, no field of the reconciler.
- A time that a Lease holds is the node's clock: `Expected` says when the mark is saved, never the Lease.
- A message of `BackupReady` holds no time that moves with a snapshot, and a pass that changes nothing sends no apply: a healthy cluster writes no status between two rehearsals.
- Both reconcilers share one `Places`, and each Job that it resumed has to be judged soon, in every pass, ready or not.
