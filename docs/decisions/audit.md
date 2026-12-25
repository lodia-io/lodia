# A tenant's audit policy is in its `ControlPlane`, and a container of Lodia's logs the events

Decided 2026-12-05.

## Decision

- **`spec.apiServer.audit.policy` is Kubernetes' own audit `Policy`, field for field.**
  Without it nothing is recorded, and the operator has no default of its own.
- **The schema refuses what kube-apiserver would refuse,** in any minor that Lodia runs.
  So a policy never stops an API server, and no condition has to report one.
- **kube-apiserver writes the events to a file in its pod, and the sidecar `audit` copies them to its own stdout.**
  The platform's collector takes them from there ([Record an audit log](../guides/audit.md)).
- **The sidecar copies each line byte for byte, and parses none.**
  Where events may be missing it writes a record of its own, an `AuditGap`.
- **`extraArgs` refuses every `audit-*` flag.**

## Why

- On kube-apiserver's own stdout the events would break.
  A container runtime cuts a long line into pieces, containerd at 16 KiB ([logger.go](https://github.com/containerd/containerd/blob/v2.4.3/internal/cri/io/logger.go#L114-L202)).
  A line of stderr, which any client causes with a failed sign-in, can land between them, and [a collector](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.167.0/pkg/stanza/operator/parser/container/config.go#L24-L25) joins it into the event.
- An event holds a request's body as it came.
  If Lodia parsed it, a client could send what the parser refuses, and its event would be dropped.
- kube-apiserver checks each rule of a policy by its own fields ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/apis/audit/validation/validation.go)), so a schema can do the same.
  A refusal later would need a condition, and a last valid policy to keep.
- The copier is one more role of `lodia-exec`, an image that every API server pod runs already.

## Rejected

- **A webhook backend:** an event names no tenant, and a tenant's administrator can make the API server dial the receiver.
  So each tenant would need a credential of the platform's.
- **Events on stdout, cut to fit one piece:** CRI-O's pieces are [8 KiB](https://github.com/containers/conmon/blob/v2.2.1/src/config.h#L6), and kube-apiserver [drops](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/plugin/pkg/audit/truncate/truncate.go#L85-L98) an event whose metadata alone is longer.
- **`tail -F` or Fluent Bit as the copier:** another project's image in every API server pod.
- **The policy in a ConfigMap, or ready-made presets:** one more input to watch, or a platform that cannot record what its customers need.
- **A default policy for all tenants:** a second place for what the `ControlPlane` already holds.

## Consequences

- An edit of the policy rolls the API server, which loads the file once.
- Events that are not copied yet when a pod or its node ends are lost, and no record says so.
  If kube-apiserver's container is killed while it writes an event, in a pod that stays, that event and the next run together in one broken line, without a record.
- The group `*` is refused for every tenant while Lodia runs 1.35, since kube-apiserver loads it only from 1.36 on ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/apis/audit/validation/validation.go#L101), `todo.md`).

## Code

- `api/v1alpha1/audit_types.go` — the policy and its rules.
  `test/api/auditpolicy_test.go` holds them to the loader of each minor, from the modules in `test/auditpolicy/`.
- `internal/auditcopy` — the copier.
- `internal/controller/workloads/render.go` — the flags, the sidecar and the hash.
- `test/e2e/audit_test.go` — `TestAuditOnKind`: a tenant's request in the log of `audit`.
