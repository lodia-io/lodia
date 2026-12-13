# A tenant's audit policy is in its `ControlPlane`, and its events go to a file that a container of Lodia's copies to its log

Decided 2026-12-05.
Built; `api/v1alpha1/audit_types.go`, `internal/auditpolicy`, `internal/auditcopy`, `lodia-tunnel audit` and Workloads hold it.

## Decision

- **`spec.apiServer.audit.policy` is kube-apiserver's `audit.k8s.io/v1` `Policy`**, field for field without its object metadata, hand-written beside the JWT authenticators' copy, since the API module imports only `k8s.io/api` and `k8s.io/apimachinery` ([field reference](../reference/api.md#controlplanespec)).
  Without `audit` nothing is recorded; there is no operator-wide default policy.
  `rules` is ordered and atomic, as kube-apiserver reads it, every list and every string has a bound, and one rule bounds the entries of all the rules together, so that the file, escaped, fits a ConfigMap.
- **The schema refuses what kube-apiserver refuses when it loads the policy**, at every minor Lodia runs, and nothing else but its bounds: kube-apiserver decodes the file strictly, with a lenient fallback, checks its group and version, validates each rule on its own fields and wants one rule at least ([reader.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/audit/policy/reader.go#L63-L101), [validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/apis/audit/validation/validation.go)), all of which a schema can hold.
  The group `*`, which kube-apiserver loads from 1.36 and 1.35 refuses ([validation.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/apis/audit/validation/validation.go#L101)), is refused for every tenant while Lodia runs 1.35 ([todo.md](../../todo.md)).
  So a policy never stops a tenant's API server, and there is no refusal at reconcile, no reason for one and no last valid policy kept.
- **A module per minor holds the schema to that minor's loader**: `test/auditpolicy/<minor>` requires the minor's `k8s.io/apiserver` and nothing of Lodia's main module, whose `k8s.io/apiserver` would lift it; `test/api` sends policies at the edges of every rule through the CRD and through each minor's loader and wants the same verdicts and, for an admitted policy, the same rules, and holds the copy's JSON paths to those every minor has ([upstream-types](../../.claude/rules/upstream-types.md)).
- **Workloads writes the policy to `<cp>-audit-policy`** beside the egress selector and the authentication configuration, as JSON with every rune a server-side apply's YAML reader refuses or changes written as a `\uXXXX` escape, which kube-apiserver reads as it reads YAML ([structured-authentication](structured-authentication.md)).
  The file is one of the API server's restart hash, since kube-apiserver loads it once at start: a policy edit rolls the API server.
  A held pass that creates a missing API server Deployment hashes the stored file, which its pods mount and which a held pass does not write, so that the grant's write of the spec's rolls them ([upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md)); the scheduler's file follows the same rule ([scheduler-configuration](scheduler-configuration.md)).
  Without `audit` the ConfigMap is deleted only once every replica of the API server runs a template that does not mount it, and never by a held pass.
- **kube-apiserver writes its events to a file** on an `emptyDir` mounted at `/var/log/kube-apiserver`: Lodia sets `--audit-policy-file`, `--audit-log-path`, `--audit-log-maxsize`, `--audit-log-maxbackup`, `--audit-log-maxage=0` and `--audit-log-truncate-enabled`, and leaves the log backend in its default `blocking` mode and JSON format with the truncation's 100 KiB per event ([audit.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/options/audit.go#L156-L180)).
  An event over 100 KiB loses its request and response objects and keeps its metadata with the annotation `audit.k8s.io/truncated`; one whose metadata alone passes the bound is dropped, counted in `apiserver_audit_error_total{plugin="truncate"}` and named in kube-apiserver's own log with an `AUDIT:` line ([truncate.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/plugin/pkg/audit/truncate/truncate.go#L74-L135), [metrics.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/audit/metrics.go#L100-L111)).
  The `emptyDir` has no `sizeLimit`: kube-apiserver bounds its files at `maxsize` times `maxbackup + 1`, `maxbackup + 2` with a removed one the copier still reads, and passing a limit would evict the API server.
- **A native sidecar `audit`, `lodia-tunnel audit` from the image of the gate, copies the files to its own stdout**, declared last among the pod's sidecars, so that the kubelet, which stops them in reverse order once kube-apiserver has exited, stops it first ([kuberuntime_termination_order.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kuberuntime/kuberuntime_termination_order.go#L69-L92)).
  - It names a file by its inode and a fingerprint of its whole first line, since a file system gives a deleted backup's inode to the next file and an event's `auditID` is whatever a client sends as `Audit-ID` ([audit_init.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/endpoints/filters/audit_init.go#L39-L50)).
  - A goroutine of its own lists the directory every 100 ms and records each file it sees, in order, apart from the loop that writes stdout, so a stalled stdout never hides a rotation.
  - After the file it holds, read to its end through the descriptor it keeps, it takes the oldest backup newer than that file, then the log file, as lumberjack renames and creates them ([lumberjack.go](https://github.com/natefinch/lumberjack/blob/v2.2.1/lumberjack.go#L195-L245)).
  - It saves its position after each write of lines and at the start of each file it moves to, and saves each gap record with the position it moves to before it writes the record, each save written aside and renamed over the last, so a restart resumes there, writes a record it finds saved before anything else, byte for byte, and, while its saves succeed and its node does not crash, repeats at most its last write and never writes another record in place of the one it was writing, unless rotation removed every file it had seen and not read to its end, at least `maxbackup + 1` rotations within one listing.
    It then has no file to save the record's position with and keeps the older one, so a restart can write again records it had written and a `FileRemoved` of its own for a loss already recorded, and loses no event; a node's crash can do the same.
    A save that fails does not stop it; a restart after one repeats everything since the last save that succeeded and may record as removed a file it had copied, and when no save succeeds between a `PositionPastEnd` and the restart, the restart resumes at the older position once kube-apiserver has written past it, losing with no record of their own the events between what the copier had copied and that position.
  - It copies each line byte for byte and never parses one: an event holds a request's body as it came, and a line a parser refuses would otherwise become the client's to drop.
  - Where events may be missing it writes a record of its own kind, one line starting `{"kind":"AuditGap","apiVersion":"lodia.io/v1alpha1",`, with a reason, `NoPosition`, `FileRemoved`, `PositionPastEnd` or `CutLine`, and a message; a first start, on an empty directory, writes none.
  - On `SIGTERM` it copies every file to its end and exits 0.
  - It writes nothing to stderr, its descriptor 2 pointed at its termination file from its start, so nothing lands between an event's partial entries, and runs with `terminationMessagePolicy: File`, which holds the error it exits on.
  - It has no probe: one that restarted it alone, while kube-apiserver still writes, would cut the event being copied.
  - It runs under the pod's `restricted` context on a read-only root, with the requests and limit of `defaults.resources.audit`, its ephemeral-storage request among them.
- **A tenant's events are told apart** by the pod's namespace, its `lodia.io/control-plane` label and the container `audit`, which the platform's log collector reads from the kubelet and the API, not from anything the tenant writes.
- **`extraArgs` refuses every `audit-*` flag** under a rule of its own: Lodia sets those it renders, and the others act only with `--audit-policy-file`.
- **Every tenant's API server reports its exit without its log**: it runs with `terminationMessagePolicy: File` and writes no termination file, since a tenant's webhook can have it write a line break and a forged klog line to its log, as kube-controller-manager and konnectivity-server can theirs ([README](https://github.com/lodia-io/lodia/blob/f419d9db/docs/README.md#a-tenant-namespace)).
- **The rehearsal's copy loads the policy and records nothing**: it keeps `--audit-policy-file` and its mount, since kube-apiserver loads the policy before any backend ([audit.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/options/audit.go#L282-L287)), and drops the log flags, the `emptyDir` and the copier ([rehearse-a-minor-step](rehearse-a-minor-step.md)).

## Why

- **A platform needs a record of who did what in a tenant**, which Lodia gave no way to keep: `extraArgs` refused every audit flag, since each names a file or acts only with one, and the pod held no file a tenant chooses.
- **The schema, not a refusal at reconcile**: every refusal of the loader is a rule on one rule's own fields, so a schema holds all of them, and a policy refused at reconcile would need a state of its own, a reason and a last valid policy kept, all for nothing.
- **A file and a container of Lodia's, not kube-apiserver's stdout**: a container runtime splits a long line into partial entries, containerd at 16 KiB ([logger.go](https://github.com/containerd/containerd/blob/v2.4.3/internal/cri/io/logger.go#L114-L202)) and CRI-O's conmon at each read of 8 KiB ([ctr_logging.c](https://github.com/containers/conmon/blob/v2.2.1/src/ctr_logging.c#L486-L540)), and a stderr line, which any client's failed authentication writes, can land between two of them, which a collector joining by file then merges into the event.
  The copier's log holds events and its own records alone, so a collector joins every event right; and a write to a local file does not wait on a container runtime that stops taking a container's output.
- **Lodia's own copier**: it reads a renamed file to its end through the descriptor it holds, resumes by a file's identity and says where events may be missing, on the Go standard library, as one role of an image every API server pod already runs.
- **`File` for every tenant's API server**: a forged `F` line in the log would be quoted into `APIServerReady`, its events and Lifecycle's messages as the exit's cause.

## Rejected

- **A webhook backend**: it needs a credential of the platform's per tenant, since an event names no tenant and a tenant's administrator can make its API server dial the receiver, and that credential is a Secret Lodia's cache does not see.
- **Events on kube-apiserver's own stdout**: its stderr lines land between an event's partial entries, as above, and a bound under the smallest split would drop whole events with ordinary metadata.
- **`tail -F` in a shell image, or Fluent Bit, as the copier**: an image of another project in every API server pod, for what a role of Lodia's image does.
- **The policy in a ConfigMap of the platform's, or named presets**: one more input to watch, or a platform that cannot say what its customers need recorded.
- **An operator-wide default policy**: a second place for what the `ControlPlane` already holds.

## Consequences

- A policy edit restarts the API server's replicas, one surge at a time.
- Events a pod's end cuts off are lost without a record: what an eviction's grace or a pod's grace running out leaves uncopied, and what a node's failure takes, the copier's files and what the container runtime had not handed to the collector; the copier on a pod's new node starts on an empty directory.
- Events cut or lost while the pod stays are lost without a record too: the event kube-apiserver's container was writing when it was killed, which its restart in the same pod joins to the next one in a line that is no JSON, a write a full disk cut short alike, and the tail of a file past the copier's position that a node's crash took with the pod still bound; the signals to alert on are the container's restart count and a record the collector's parser refuses ([operations](../guides/audit.md)).
- Neither the copier's saves nor kube-apiserver's file is synced to the node's disk, so after a node's crash with the pod still bound a restart repeats what the copier had copied since its last save that reached the disk, and, when the crash took the log file's first line, writes a `FileRemoved` record for that file that names rotation and copies every kept backup again from its start ([operations](../guides/audit.md)).
- A collector more than one of the kubelet's rotations behind the copier's log loses lines to the kubelet's compression and removal of rotated files, with no record.
- A copier that exits is restarted by the kubelet, and its pod is not ready meanwhile, as with every sidecar of the pod.
- A tenant loses the line kube-apiserver, kube-controller-manager and konnectivity-server exit on from `APIServerReady`, which says where to read it: an `extraArgs` mistake, a failed post-start hook, an etcd unreachable at start.
- `sourceIPs` holds what reaches the API server, which the "Client addresses" paragraph of [operations](../guides/audit.md) gives per mode and per client.

## Code

- `api/v1alpha1/audit_types.go` — the copy and its rules; `test/api/audit_test.go` holds each rule, each bound at its figure and past it, and a policy at the bounds applied as a ConfigMap on envtest.
- `test/auditpolicy/<minor>` and `test/api/auditpolicy_test.go` — the modules, their guard, the drift test and the differential test.
- `internal/auditpolicy` — the file; `internal/yamlsafe` — its escapes.
- `internal/controller/workloads/render.go` — `configMaps`, the flags, the volumes and `audit`; `workloads.go` — `storedFiles`, `deleteAuditPolicy`; `rehearsalcopy.go` — the copy; `audit_internal_test.go` and `audit_test.go` hold them, the latter with kube-apiserver of envtest writing the rendered file and the copier copying it.
- `internal/auditcopy` and `cmd/lodia-tunnel` — the copier, its tests rotating with lumberjack itself.
- `test/e2e/audit_test.go` — a tenant's request in its `audit` container's log, and a policy edit that rolls the API server.
