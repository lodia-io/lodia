---
paths:
  - "internal/controller/**"
  - "internal/consistency/**"
  - "internal/statuswrite/**"
  - "internal/objectwrite/**"
---

# Conditions while a controller waits

- What exists gives a readiness condition its status, and what stops its writer gives the reason ([decision](../../docs/decisions/conditions-report-availability.md)).
  The builder makes each of its own by one function, `statuswrite.Report`, of what a pass found: what exists, counted, what is awaited, what was refused, and the notes.
  A part of the builder returns that as `statuswrite.Found` and writes no status, and no code of it makes such a condition by hand.
  PKI is the one exception: `CertificatesReady` and `certificatesNotAfter` are its answer, which `Answered.Lay` puts over the status, and nothing where a run could not look.
- A writer that waits for another condition at a new generation leaves its own at the generation it last described; only a wait at the generation it already describes is False, `WaitingFor<X>` ([decision](../../docs/decisions/independent-controllers.md)).
  The builder does so while what it reports exists; over what is not there its wait is False at the object's own generation.
- A refusal leaves availability as it is: a readiness condition keeps the status of what exists and serves, True under the refusal's reason (`Refused`, `ObjectsControlledElsewhere`, `AuthenticationInvalid`, `SecretNotFound`) or False under its own while that does not serve, with the refusal at the end of its message and the generation it describes, and is the refusal itself while what it reports is missing.
  The other writers do it with `statuswrite.Refusing`.
  `CertificatesReady` is False as soon as one Secret cannot be written, and an object that another owner keeps is not there: a Secret, the `Etcd`, a Deployment, a route or its policy, a Service.
- Tenant, whose `AccessReady` and `AddonsApplied` each say that every object is applied, applies past an object refused, and is True under a refusal only while every object refused exists and every other is applied, but for a workload that waits for its ConfigMap.
- A writer held by `status.target.operatorRevision` reports what runs, at the generation its condition describes; the builder does so by the same function, as for any other wait ([decision](../../docs/decisions/held-writes-by-dry-run.md)).
  While a condition of its is not True or names a refusal (`contract.Refusals`), it sends, after the pass's last write, the grant's writes under that condition by dry run (`Pass.Try`), but for the request to etcd-druid, and runs Lodia's own checks on that render.
  A dry run refused is `Refused`, which holds every grant, and one that a webhook of the management cluster does not support (`apistatus.DryRunUnsupported`) is `RefusedBeforeHold`, which is granted in the window.
  A refusal that the pass meets itself, of a creation or of another owner's object, keeps its own reason and comes first.
  A pass of the builder that is not held and waits, as for a lost key, tries what it only looked at, and that only while a refusal is on record or stands against the object; a webhook that supports no dry run leaves what stood before it.
- `internal/objectwrite` keeps the last verdict on each object, by the write or the dry run, until the object is answered otherwise or rendered no more (`Pass.Refusals`).
  A new process has none, so it leaves a refusal on record until it has a verdict on every object of that condition, or until the count turns the status.
  A pass that could not look for the credentials of a class leaves theirs, too.
  `Found.Untold` names the reasons that stand so.
  A held pass's own write of other content says nothing of the grant's.
  The request to etcd-druid has a verdict of its own (`Object.Apart`), which goes once none is due or it has to wait for etcd-druid's Deployment.
- Every wait of Tenant, held or not, keeps a condition that describes an earlier generation, as the second rule says, and an `AddonsApplied` that is `Refused`, `ObjectsControlledElsewhere` or `Applying`: a lost access undoes no observation, and a held pass writes True over a wait at the generation it names.
- Every pass over a `ControlPlane` starts with the `Begin` of its controller's record, before it reads anything, and comes back after `consistency.Stale` while that says no without an error; from then on it decides from its cached copy alone, its checks for a pause and a deletion included, but for what the next rule decides ([decision](../../docs/decisions/a-pass-starts-from-the-cache.md)).
  A reconciler writes with the `Client` and reads live with the `Reader` of its record, which `newControllers` gives it, sends an apply as unstructured content (`consistency.Content`), and names each kind that it watches, and writes or reads live, in `operator.Kinds`; its ClusterRole needs `get` on each, for a write that got no answer; one that is built as a literal has no record, and begins every pass at once.
  `ComponentCredential`'s writer reads its object with its own live `Reader` and `get` on `componentcredentials`, since its watch drops changes of status, and its `Ready` keeps its status under `WaitingForAccess`.
- Every status is written by `statuswrite.Write`, a patch of what the pass has found to differ, locked on the version of the copy that it goes over, and one writer of an object at a time ([decision](../../docs/decisions/independent-controllers.md)).
  That copy is the newest of three: the one that the pass read, the cached one, and what the last write of the object by this process left.
  A status that holds a decision, as the builder's does, is decided inside the function that `Write` takes, so by the copy that it goes over, and is neither decided nor written where a pause or a deletion has come or gone since the pass read.
  It goes through the client of the controller's record, so the next pass over that object finds it in the cache.
  A condition that a pass could not look at yet is `statuswrite.FirstPass`, and only while that copy holds none of its type; the builder has none: what no pass of its has looked at is not there.
  The builder's finalizer takes the same turns (`statuswrite.Finalizers`): it goes on no copy that is paused or being deleted, and the pass goes on with the copy that this leaves.
- A conflict of such a write is no failure: each `Reconcile` that sends one calls `consistency.ComeBack`.
- A writer records no event itself: its `statuswrite.Writer`, built at the call from its `Client`, field manager and `Events`, records one per transition of a condition it writes, with [its line of the log](messages.md); `SetupWithManager` sets `Events` from `GetEventRecorder("lodia.io/<controller>")`, a reconciler built as a literal records nothing, and its ClusterRole needs `create` and `patch` on `events.k8s.io` `events`.
