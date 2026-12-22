# A readiness condition says whether a tenant works, not how far a change has come

Decided 2026-10-30.

## Decision

- **A readiness condition is True while what it names serves.**
  `APIServerReady` needs a ready pod of each component, and `DatastoreReady` etcd's quorum.
  `ControllersLeading` needs a controller manager and a scheduler that lead, and is True as well while Health [holds the controller manager](controller-manager-hold.md).
- **A rollout shows elsewhere:** in the counts in `status`, in the condition's message, and in `Progressing`.
- **A refused change takes no availability away.**
  While an API server refuses an object, the condition keeps its status.
  A True one takes the refusal's reason, and its message ends with the refusal.
  It goes on describing the generation it had, so the edit does not read as taken up.
  If what it reports does not exist yet, the refusal is the whole condition, and it is False.
- **Four conditions do turn False over an object of their own controller's that another owner keeps:** `CertificatesReady` over a Secret, `DatastoreReady` over the `Etcd`, `RoutesReady` over a route or its policy, and `LoadBalancerReady` over a Service.
  Over a Secret of PKI's that they read, `Reachable`, `ControllersLeading` and `AddonsApplied` do as well.
  `CertificatesReady` is False, too, as soon as one Secret cannot be written.
- **Lifecycle computes `Ready` from the others**, and nothing in it waits for a node.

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
- In `APIServerReady` what Lodia stops on purpose counts as available: the controller manager of a tenant that is [restored and not yet released](restore-replaces-the-source.md), or [held](controller-manager-hold.md).
  `ControllersLeading`, and with it `Ready`, stays False until the restored tenant is released.
- No controller reads another's message to decide something: the reason and the status say it all.
  Workloads reads one of its own, its note of a JWT authenticator that is left out (`notes` in `issuers.go`).
  So a new refusal needs a reason of its own, and a place in `contract.Refusals`, or Lifecycle does not stop for it.

## Code

- `internal/statuswrite` — `Refusing` and `Described`, with which the writers report a refusal.
  Tenant does it with `Refusing` for `AccessReady`, and with `standing`, in its own `tenant.go`, for the addons.
- `internal/contract/names.go` — `Refusals`, the reasons that stand for one.
- `internal/controller/lifecycle/lifecycle.go` — what `Ready` is made of, and in which order.
  `TestReadyFollowsTheReadinessConditions` and `TestReadyTrueTakesTheFirstRefusalAmongItsInputs` hold it.
