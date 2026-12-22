# One controller decides what a control plane runs, and builds it in the same pass

Decided 2026-12-21.

## Decision

**The builder**, the controller `controlplane`, decides what a tenant may run, and writes its Services, its routes, its etcd and its Deployments.
The other controllers [stay apart](independent-controllers.md).

A pass takes these steps:

1. It decides by what is on record: the target, the slot in the fleet, the step of an upgrade, the last member of etcd that lost writes.
2. If that moves one of the four, it writes the status and ends, unless the move has to wait after all.
   The next pass acts on it.
3. Otherwise its parts act, and each says what it found: the Services and routes first, then etcd, then the Deployments.
   The pass that finds a first ready member writes those too.
4. It writes the status, and in [its turn](independent-controllers.md) decides again, by the newest copy with what was found laid over it.

Its rules:

- **Nothing acts on a decision that is not on record**, so a new process goes on where the last one stopped.
- **To decide again on what was just written moves nothing.**
  Otherwise two passes would write in turns for ever.
- **A part writes no status and stops no other part.**
  It returns what exists, what it waits for, what was refused and its error, and one function [makes a condition of that](conditions-report-availability.md).
- **Each part has 40 seconds.**
  A webhook may take [30 at most](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/admissionregistration/validation/validation.go#L443-L445), so the API server's verdict comes first.
- **A slot is taken under a fence**, held from a second count of the fleet to the write.
  A write waits for it 40 seconds at most, before its turn.
- **A fleet that cannot be read stops only the change that needs a slot.**
- **What etcd's sampler tells is decided again until a pass finds it on record.**
  It dials etcd, so it stays a controller.
- While a tenant is paused, the status alone is written.
- While it is deleted nothing is built, and [its API servers end before their etcd](api-servers-end-before-etcd.md).

## Why

- Controllers that share this work tell each other of every step through the status.
  Each step takes a write, an event and a pass of the other, and a new tenant waits for all of them.
- The one that decides goes by what the other said last, which can be older than the objects.
  Here a grant rests on what the same pass has found.
- A pass that finds nothing to change [sends nothing](a-pass-starts-from-the-cache.md), so one more part in it costs processor time alone.
- HyperShift builds a control plane so: [a loop over its components](https://github.com/openshift/hypershift/blob/0a5e8e3d597e98413099a62238ec8e5948fe9fef/control-plane-operator/controllers/hostedcontrolplane/hostedcontrolplane_controller.go#L1566-L1574) goes on past one that fails.

## Rejected

- **A status written by each part:** several writes in a pass, and between them a decision by half of what it found.
- **One deadline for the whole pass:** a part that hangs would take the time of those after it.
- **A pass that acts at once on what it decides:** after a crash nobody would know that the slot was taken.
- **A filter on what wakes it:** it [reads nearly every field](a-controller-wakes-for-what-it-reads.md).

## Consequences

- A change that needs two decisions takes two passes: the grant of a release is on record before its first object is written.
- A webhook that hangs holds each worker whose pass writes an object that it checks, for three minutes at most.
  A new process of Lodia sends each object once, so then all tenants wait behind it, and what runs goes on.
- A failure brings the pass back after a second, then after twice as long each time, up to a minute.
- What the builder does grows in a part's package, and not in the pass.
- What another controller writes to the status while a pass runs stays: the write [names only what changed](independent-controllers.md), and the last decision goes by it.

## Code

- `internal/controller/controlplane` — the pass, held by `controlplane_test.go`.
  `TestAPassOverWhatAWholePassWroteMovesNothing` holds the second rule over whole passes, and `expectNoMoveAfter` over every case of the decision.
- `internal/controller/lifecycle` — the decision, its fence and the write.
- `internal/controller/workloads` — the parts `Expose` and `Deploy`, and `End`.
- `internal/controller/datastore` — etcd's part: `Look`, `Build` and `Finalize`.
- `internal/statuswrite/report.go` — the condition that is made of what a part found.
