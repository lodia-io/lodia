# A message says what is wrong, why, and what a person does

Decided 2026-12-26.

## Decision

- A condition, an event, an error and a line of the log are each written for a person who sees nothing else, perhaps at night.
- It names the object and the cause.
  It gives an order only where somebody has to act, and one that can be followed in that state.
- What takes more words stands on a page of the docs, which the message links.
- [The rule](../../.claude/rules/messages.md) holds the form of each.

## Why

- Whoever runs a cluster reads its `ControlPlane`, and need not have access to the namespace where Lodia's log is.
- An order that cannot be followed is worse than none, since somebody tries it.
- An event goes after an hour by default ([options.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controlplane/apiserver/options/options.go#L129)), so the log has a line beside each.
- The answer to a refused write names the policy or the quota.
  The Deployment controller, too, puts it whole into its condition and its event ([sync.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/deployment/sync.go#L286-L295)).
- An answer that holds an ID or a time is another message at each try, and so another write of the status.
  cert-manager takes IDs out for that reason ([sync.go](https://github.com/cert-manager/cert-manager/blob/v1.22.0/pkg/controller/acmechallenges/sync.go#L226-L245)).
- Go asks for errors in lower case and without a full stop, since they stand inside other text ([Error Strings](https://go.dev/wiki/CodeReviewComments#error-strings)).
- Kubernetes asks not to log an error that is returned, and not to begin it with "failed to" ([logging.md](https://github.com/kubernetes/community/blob/fe52063599ddeecef8f13aaa405d5d382e87ba49/contributors/devel/sig-instrumentation/logging.md#what-method-to-use)).
- Its API conventions want a validation message that says what users can do rather than what they cannot ([api-conventions.md](https://github.com/kubernetes/community/blob/fe52063599ddeecef8f13aaa405d5d382e87ba49/contributors/devel/sig-architecture/api-conventions.md#error-messages)).

## Rejected

- **The reader sent to the controller's log**, as by Cluster API's `Machine` after an unexpected error ([machine_controller_status.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.1/core/reconcilers/machine/machine_controller_status.go#L108-L117)): not everybody who reads the object can read that log.
- **The first cause kept while the reason stays**, as in the Deployment controller's condition ([deployment_util.go](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/deployment/util/deployment_util.go#L126-L132)): the message would name a quota that is mended, while a policy refuses now.
- **A capital at the start of a line of the log**, as Kubernetes asks ([logging.md](https://github.com/kubernetes/community/blob/fe52063599ddeecef8f13aaa405d5d382e87ba49/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines)): etcd's lines have none ([etcd.go](https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/etcd.go#L321-L322)), and it tells nobody more.

## Consequences

- The words of a message change with any release.
  A script goes by the reason, which is part of the API.

## Code

- `internal/apistatus`, `internal/objectstore` — how an answer is quoted.
- `internal/statuswrite`, `internal/faillog` — the line beside an event, and the one of a step that fails.
- `.claude/rules/messages.md` — the rule for whoever writes a message.
