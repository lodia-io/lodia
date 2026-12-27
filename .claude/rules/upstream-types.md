---
paths:
  - "api/v1alpha1/admission_types.go"
  - "api/v1alpha1/authentication_types.go"
  - "api/v1alpha1/audit_types.go"
  - "api/v1alpha1/scheduler_types.go"
  - "internal/schedulerconfig/**"
  - "test/schedulerconfig/**"
  - "internal/authnconfig/**"
  - "internal/auditpolicy/**"
  - "test/auditpolicy/**"
  - "internal/admissionconfig/**"
  - "test/admissionconfig/**"
---

# Upstream's types copied into the API

- `api/v1alpha1/authentication_types.go` is kube-apiserver's `JWTAuthenticator` field for field, and changes only with `internal/authnconfig/drift_test.go` passing ([decision](../../docs/decisions/structured-authentication.md)).
  A bump of `k8s.io/apiserver` that changes the type adds the field to the copy with its bounds, and the schema refuses it while a tenant can run a minor older than the first that knows it, since the builder renders the file at the version a tenant runs, which trails `spec.version` through a minor step.
- `api/v1alpha1/audit_types.go` is kube-apiserver's `audit.k8s.io/v1` `Policy` field for field, without its object metadata, and holds the JSON paths every minor Lodia runs has: `test/api`'s drift test compares them with the intersection of the paths each module of `test/auditpolicy/<minor>` prints, so a field a newer minor adds stays out until every minor Lodia runs has it.
  Its schema refuses what kube-apiserver of any of those minors refuses, and nothing else but its bounds and the group `*` while a tenant can run 1.35, which `test/api`'s differential test holds through the same modules; a module per minor requires that minor's `k8s.io/apiserver` and nothing of Lodia's main module, and the guard test holds the modules to `versions.Minors()`.
- `api/v1alpha1/admission_types.go` is the configurations of kube-apiserver's plugins `EventRateLimit` and `PodSecurity`, `enforce-version` as `enforceVersion`, `audit` and `warn` alike, and the same drift and differential tests hold it through `test/admissionconfig/<minor>` ([decision](../../docs/decisions/admission-configuration.md)).
  A refusal of Lodia's own is marked so among the cases of `test/api/admissionconfig_test.go`, which fail once a minor refuses it too or the schema admits it.
  EventRateLimit's loader drops a field that it does not know, so no case alone shows that a name is wrong: the comparison of what it loads with the file does.
  These modules require `k8s.io/kubernetes`, whose staging modules `go list -m all` does not find without a `replace` for each; `go build`, `go mod tidy` and the guard's `go list -deps` need none.
- `api/v1alpha1/scheduler_types.go` is the `type` of kube-scheduler's `NodeResourcesFitArgs.scoringStrategy` and the `name` and `weight` of its `resources`, which every minor Lodia runs loads alike, and nothing else of it ([decision](../../docs/decisions/scheduler-configuration.md)).
  Its schema refuses what kube-scheduler of any of those minors refuses, and besides it only the seven refusals of Lodia's own that `test/api/schedulerconfig_test.go` counts; a field of upstream's strategy joins only with cases that run through the binary of every minor, and `RequestedToCapacityRatio` stays out, as EKS's shape leaves it out, which also keeps a tenant from v1.35.11's panic on it without its shape.
  `resources` is an atomic list with a rule that names each resource once, since the API server writes its default whole and, after a server-side apply that left the field out, those entries belong to no field manager, so a list keyed by `name` would keep them beside the ones a later apply names.
