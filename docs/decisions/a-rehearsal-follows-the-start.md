# A rehearsal takes no step in the pass that makes the etcd ready, nor in the one that makes its Job

Decided 2026-12-20.

## Decision

- **A `ControlPlane`'s rehearsal takes a step only in a pass that found `DatastoreReady` `True` before it wrote anything.**
  The pass that writes `True` takes none, and `BackupReady` says that the next step waits for `DatastoreReady`.
- **The pass that makes a Job ends there, and the next puts its mark.**
  The Job's own event brings that pass.

## Why

- Workloads waits for `DatastoreReady`, and the mark dials an etcd that may not answer for ten seconds, which holds up the pass that writes it.
- The Job controller writes the status of a new suspended Job at once ([job_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/job/job_controller.go#L1186-L1192)).
  A mark patched under the resourceVersion that the pass made the Job with conflicts, and the pass fails.

## Consequences

- The first Job is made in the pass after the one that writes `True`, and its mark is put in the pass after that.
- A pass that finds the Job unmarked puts the mark whatever pass made the Job, so a crash between the two loses nothing.

## Code

- `internal/controller/datastore/cycle.go` — `takeStep`: `TestARehearsalTakesNoStepInThePassThatWritesDatastoreReadyTrue`, `TestAJobIsMarkedByThePassAfterTheOneThatMadeItWithoutAConflict`.
