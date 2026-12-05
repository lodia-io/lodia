---
paths:
  - "api/v1alpha1/authentication_types.go"
  - "api/v1alpha1/audit_types.go"
  - "internal/authnconfig/**"
  - "internal/auditpolicy/**"
  - "test/auditpolicy/**"
---

# Upstream's types copied into the API

- `api/v1alpha1/authentication_types.go` is kube-apiserver's `JWTAuthenticator` field for field, and changes only with `internal/authnconfig/drift_test.go` passing ([decision](../../docs/decisions/structured-authentication.md)).
  A bump of `k8s.io/apiserver` that changes the type adds the field to the copy with its bounds, and the schema refuses it while a tenant can run a minor older than the first that knows it, since Workloads renders the file at the version a tenant runs, which trails `spec.version` through a minor step.
- `api/v1alpha1/audit_types.go` is kube-apiserver's `audit.k8s.io/v1` `Policy` field for field, without its object metadata, and holds the JSON paths every minor Lodia runs has: `test/api`'s drift test compares them with the intersection of the paths each module of `test/auditpolicy/<minor>` prints, so a field a newer minor adds stays out until every minor Lodia runs has it.
  Its schema refuses what kube-apiserver of any of those minors refuses, and nothing else but its bounds and the group `*` while a tenant can run 1.35, which `test/api`'s differential test holds through the same modules; a module per minor requires that minor's `k8s.io/apiserver` and nothing of Lodia's main module, and the guard test holds the modules to `versions.Minors()`.
