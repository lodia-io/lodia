# While something is wrong, a held controller tries the release's writes by dry run

Decided 2026-11-28.

## Decision

A tenant can wait for a release of Lodia for a day or more, and its controllers change little meanwhile ([release-by-grant](release-by-grant.md)).
So they would not notice that a quota, a policy or a webhook no longer refuses a write.

- While `APIServerReady`, `RoutesReady`, `LoadBalancerReady`, `AddonsApplied` or `DatastoreReady` is not true or names a refusal, its controller sends the grant's writes as a dry run on every pass.
- A write that is refused is `Refused`, and the release waits until that has ended.
- A webhook that takes no dry run gives no verdict.
  That is `RefusedBeforeHold`: the release still comes, in the window and in a slot, since only the real write can tell.
- The builder does the same where it waits for something else, such as a lost key, but only over a refusal, under whatever reason the condition has by then.
  A new process so learns that a refusal is over, and the creation of a tenant costs no dry run.
  A webhook that takes no dry run tells it nothing there, since no release waits.
- No answer at all is no verdict: the refusal that was there stands.
  A new process of [the builder](one-controller-builds-a-control-plane.md) knows it from the condition alone, and keeps it there until the status turns.
- The dry runs come after the last write of the pass.
  A webhook that hangs takes its time on each of them, in every pass, and must not hold up what is written.

## Why

- The refusal in the condition is the one that the grant would meet now.
  Whoever removes its cause sees it go with the next pass.
- A grant over a refusal that still stands would take a slot only to fail in it.
- A dry run passes admission as the write does: a quota [counts it](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/resourcequota/controller.go#L239-L249) without using it up, and a webhook without side effects [is called](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go#L248-L255).
- A tenant that waits with nothing wrong costs no request more.

## Rejected

- **The refusal's text, carried from pass to pass:** some passes lost it, and others kept it after its cause was gone.
  A release then failed in its slot over a cause that still stood.
- **A dry run on every pass:** every tenant that waits would send its whole render again and again, for refusals that are not there.
- **A dry run only under a refusal's reason:** one pass that finds a pod not ready writes a reason of its own.
  The trial ends, and the release is granted over a cause that still stands.
- **A grant at once where no dry run can tell:** a tenant that works would roll outside its window.

## Consequences

- This is no rehearsal of a release.
  What the release itself brings meets the first tenants in their slots, and the limit stops it there.
- Only an old webhook of the management cluster leads to `RefusedBeforeHold`: `admissionregistration.k8s.io/v1` [takes none](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/admissionregistration/validation/validation.go#L219-L228) that refuses dry runs.

## Code

- `internal/objectwrite/trial.go` — the dry runs of the builder, and what a condition says of them.
  `TestATrialIsOfWhatTheWritesOfThePassLeaveOpenAndEachPassMakesItAgain` holds which objects are tried.
- `Tries` in it — when they are due.
  `TestAPassTriesWhatItOnlyLookedAtWhileARefusalIsOnRecord` and `TestAPassTriesWhatARefusalStandsAgainstUnderAnyReason` hold that for a pass that only waits.
- `hold` in `internal/controller/tenant/tenant.go` — both, for Tenant.
- `internal/apistatus/dryrun.go` — a webhook's "no verdict".
- `TestAHeldPassTriesTheGrantOnlyUnderARefusal` holds when a pass tries.
  Over a condition that is not true, `TestAHeldPassTriesTheGrantOverAConditionNotTrue` (Tenant), `TestAHeldWaitTriesTheGrantThroughADipOfItsCount` (the builder) and `TestAHeldPassOverALostQuorumTriesTheGrantAgain` (the builder, of etcd) do.
  `TestARefusalNoDryRunCanTryIsGrantedInTheWindowAndASlot` holds what is granted.
