# One controller decides what a control plane runs, and builds it in the same pass

Decided 2026-12-21.

## Decision

**The builder**, the controller `controlplane`, decides what a tenant may run, and writes its Services, its routes, its certificates and keys, its etcd and its Deployments.
The other controllers [stay apart](independent-controllers.md).

A pass takes these steps:

1. It decides by what is on record: the target, the slot in the fleet, the step of an upgrade, the last member of etcd that lost writes.
2. If that moves one of the four, it writes the status and ends, unless the move has to wait after all.
3. Otherwise its parts act, and each says what it found: the Services and routes first, then PKI for their hosts, etcd, and the Deployments once it [is on record](an-api-server-waits-for-etcd.md).
4. It writes the status, and in [its turn](independent-controllers.md) decides again, by the newest copy and what was found.

Its rules:

- **Nothing acts on a decision that is not on record**, so a new process goes on where the last stopped.
- **To decide again on what was just written moves nothing.**
  Otherwise two passes would write in turns for ever.
- **A part leaves the status to the pass, and stops no other part.**
  It returns what exists, what it waits for, what was refused and its error, and one function [makes a condition of that](conditions-report-availability.md).
  PKI returns its conditions as they are.
- **Each part has 40 seconds, and a run of PKI a minute.**
  A webhook may take [30 at most](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/admissionregistration/validation/validation.go#L443-L445), so the API server's verdict comes first.
  The four Secrets of an etcd generation count only together, and a webhook that hangs takes [ten seconds](https://github.com/kubernetes/api/blob/v0.37.2/admissionregistration/v1/types.go#L907-L908) of each by default.
- **A slot is taken under a fence**, held from a second count of the fleet to the write.
  A write waits for it 40 seconds at most, before its turn.
  A fleet that cannot be read stops nothing else.
- **What etcd and the Deployments need of PKI stays in memory, without a private key:** the newest whole generation of etcd's certificates, the [restart times](trust-ends-with-a-restart.md), the public keys.
- **PKI runs only once something that its last run read has changed, or a time has come**, such as a renewal's.
  After a run that failed, or left `CertificatesReady` not True, it runs in the next pass too.
  One that could not look leaves the last answer, and without one the Deployments wait.
- **What dials etcd stays a controller of its own,** as [its members'](lodia-runs-etcd-itself.md), and the builder goes by its record.
- While a tenant is paused, its status alone is written, and that of its rotations.
- While it is deleted nothing is built, and [its API servers end before their etcd](api-servers-end-before-etcd.md).

## Why

- Controllers that share this work tell each other of every step through the status.
  Each step takes a write, an event and a pass of the other, and a new tenant waits for each.
- The one that decides goes by what the other said last, which can be older than the objects.
- A pass that finds nothing to change [sends nothing](a-pass-starts-from-the-cache.md), so one more part in it costs processor time alone.
  A run of PKI lists Secrets, so it is skipped.
- HyperShift's [loop over its components](https://github.com/openshift/hypershift/blob/0a5e8e3d597e98413099a62238ec8e5948fe9fef/control-plane-operator/controllers/hostedcontrolplane/hostedcontrolplane_controller.go#L1566-L1574) goes on past one that fails.

## Rejected

- **A status written by each part:** several writes in a pass, and between them a decision by half of what it found.
- **One deadline for the whole pass:** a part that hangs would take the others' time.

## Consequences

- A webhook that hangs holds each worker whose pass writes what it checks, for 220 seconds, dry runs included.
  After a start each object is sent once, so all tenants wait, and what runs goes on.
- A failed pass comes back after a second, then after twice as long, up to a minute.

## Code

- `internal/controller/controlplane` — the pass, held by `controlplane_test.go`.
  `TestAPassOverWhatAWholePassWroteMovesNothing` holds the second rule.
- `internal/controller/lifecycle` — the decision, its fence and the write.
  `expectNoMoveAfter` holds the second rule there.
- `internal/controller/workloads` — the parts `Expose` and `Deploy`, and `End`.
- `internal/controller/pki/answer.go` — PKI's part: `Answer`, held by `answer_test.go`.
- `internal/controller/datastore` — etcd's part: `Look`, `Build` and `Finalize`.
- `internal/statuswrite/report.go` — the condition that is made of what a part found.
