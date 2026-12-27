# A readiness condition says whether a tenant works, not how far a change has come

Decided 2026-10-30.

## Decision

- **A readiness condition is True while what it names serves.**
  `APIServerReady` needs a ready pod of each component, and `DatastoreReady` etcd's quorum, and that it takes writes.
  `ControllersLeading` needs a controller manager and a scheduler that lead, and is True as well while Health [holds the controller manager](controller-manager-hold.md).
- **A rollout shows elsewhere:** in the counts in `status`, in the condition's message, and in `Progressing`.
- **What exists gives the status, and what stops the writer gives the reason.**
  A refused change, or one that has to wait, takes no availability away:

| What the condition reports | Nothing stops it | It waits, or it failed | It was refused |
|---|---|---|---|
| is not there | False: what is awaited | False: what is awaited; after a failure it stays as it was | False: the refusal |
| serves | True | True | True, by the refusal's reason |
| does not serve | False | False | False, and the refusal ends the message |

- **Where nothing stops the writer, or nothing is there, the condition describes the spec as it is now.**
  Elsewhere it keeps the generation that it had, so an edit does not read as taken up.
- **While a tenant waits for a release the same table holds**, and `Progressing` says what it waits for.
- **What another owner keeps is not there.**
  So `CertificatesReady` turns False over a Secret, `DatastoreReady` over the `Etcd`, `APIServerReady` over a Deployment, `RoutesReady` over a route or its policy, and `LoadBalancerReady` over a Service.
  Over a Secret of the builder's that they read, `Reachable`, `ControllersLeading` and `AddonsApplied` do as well.
- `CertificatesReady` is False, too, as soon as one Secret cannot be written.
- **A refusal stands until the object is taken**, by a write or [a dry run](held-writes-by-dry-run.md), or is wanted no more.
  A new process of the builder keeps the one that it finds until it has tried the object itself, or until the status turns.
- **The builder computes `Ready` from the others**, and nothing in it waits for a node.

## Why

- A rollout that starts a new pod before it stops an old one never stops serving.
  A `Ready` that dropped for it would report an outage that is not there.
  A single etcd member has no second one, so its roll is an outage, and `Ready` shows it.
- Cluster API asks the same of a control plane's `Available` ([contract](https://github.com/kubernetes-sigs/cluster-api/blob/v1.14.3/docs/book/src/developer/providers/contracts/control-plane.md#L756-L759)).
- A refusal waits for the platform or the owner to mend it while the tenant serves, so it must not page as an outage.
  `Progressing` says that the change has failed, which has [an alert of its own](../operate/alerts.md#lodiaupgradefailed).

## Rejected

- **The addons' pods as a part of `Ready`:** they need a node and a CNI, and an owner joins nodes only once the control plane is `Ready`.
  `AddonsAvailable` reports them.

## Consequences

- `Ready` can be True under the reason of a refusal.
- `DatastoreReady` is False over [a full etcd](free-a-full-etcd.md), on which an API server starts and serves reads, so the Deployments do not wait for it.
- In `APIServerReady` what Lodia stops on purpose counts as available: the controller manager of a tenant that is [restored and not yet released](restore-replaces-the-source.md), or [held](controller-manager-hold.md).
  `ControllersLeading`, and with it `Ready`, stays False until the restored tenant is released.
- No controller reads another's message to decide something: the reason and the status say it all.
  So a new refusal needs a reason of its own, and a place in `contract.Refusals`, or no upgrade and no release stops for it.

## Code

- `Report` in `internal/statuswrite/report.go` — the table, for the builder, but for what PKI says.
  `TestAConditionIsMadeOfWhatAPassFoundByOneTable` holds each cell.
- `Refusing` in `internal/statuswrite/statuswrite.go` — how the others report a refusal.
  Tenant does it so for `AccessReady`, and with `standing`, in its own `tenant.go`, for the addons.
- `internal/contract/names.go` — `Refusals`, the reasons that stand for one.
- `internal/controller/lifecycle/lifecycle.go` — what `Ready` is made of, and in which order.
  `TestReadyFollowsTheReadinessConditions` and `TestReadyTrueTakesTheFirstRefusalAmongItsInputs` hold it.
