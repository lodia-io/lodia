# Lodia runs no admission webhook: the API server checks objects by itself

Decided 2026-10-25.

## Decision

- **The schema of a CRD checks its objects**, with CEL rules and OpenAPI constraints.
  It fills in defaults too, but [none below an object that is absent](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting/algorithm.go#L34-L58), so a controller repeats them.
- **What a schema cannot see, an admission policy of the chart checks.**
  That is who may ask for a kubeconfig or a rotation, and who may write the documents of the public discovery.
  It is also whether a deletion is confirmed, and that a `ControlPlane`'s orphans no object.
- **What depends on another object is accepted, and reported if it is wrong.**
  A `DatastoreClass` that does not exist becomes a condition with a reason.
- **`v1alpha1` is the only version served and stored.**
  A later one has to convert with `strategy: None`.
  A conversion webhook would be an exception, with a decision of its own.
- **The same holds inside a tenant:** a lock on its writes would be a policy that Tenant applies.
  Not built.

## Why

- A webhook that fails closed turns an outage of Lodia into one of its API: nobody could change a tenant just when they have to.
  One that fails open skips the check without a word.
- The API server runs the [rules of a schema](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#validation-rules) and the policies itself, and envtest shows in a test what they refuse.
- Lodia needs no serving certificate for a webhook, and its chart no order of installation.

## Rejected

- **A webhook for richer checks:** those look at other objects, and a condition explains them better than a refusal.
- **A webhook for defaults alone:** the schema fills them in.

## Consequences

- Some specs that cannot work are accepted, and only `status` says so.
- A policy without its binding admits everything, and so does a binding without its policy ([policy_source.go](https://github.com/kubernetes/kubernetes/blob/v1.35.10/staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/generic/policy_source.go#L296-L322)).
  So a controller that relies on one first sees that both are in force.
  A request that was created before they were is refused for good, since no policy has checked it.
- An administrator of the management cluster can take any policy away, and [is trusted](who-is-trusted.md) not to.
- `strategy: None` changes only `apiVersion` ([versioning](https://github.com/kubernetes/website/blob/snapshot-initial-v1.37/content/en/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definition-versioning.md#L44-L50)).
  So the shape that `v1alpha1` has when it is frozen stays for good, but for additions.

## Code

- `api/v1alpha1/*_types.go` — the rules and the defaults, as markers, held by `validation_test.go`, `credentialrotation_test.go` and `componentcredential_test.go` in `test/api`.
- `api/policies/`, `charts/lodia/templates/discovery.yaml` — the policies, held by `policy_test.go`, `credentialrotationpolicy_test.go` and `discovery_test.go` in `test/api`.
- `internal/admissionpolicy` — when a policy is in force.
