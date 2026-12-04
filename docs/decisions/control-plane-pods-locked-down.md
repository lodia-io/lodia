# A control plane's pods run `restricted` on a read-only root

Decided 2026-12-02.
Built; `internal/controller/workloads` holds it for the pods Workloads renders, and etcd-druid's pods wait on [`todo.md`](../../todo.md).

## Decision

- **Every container of a pod Workloads renders runs under Pod Security's `restricted` profile**: the API server's, the controller manager's and the scheduler's Deployments and the rehearsal's copy, init containers and native sidecars included.
  One helper, `restricted` in `internal/controller/workloads/render.go`, sets the pod's and every container's context:
  - the pod: user and group 65532, `runAsNonRoot`, `seccompProfile: RuntimeDefault`, which at pod level also covers an ephemeral container, which Pod Security checks again when one is added ([visitor.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/pod-security-admission/policy/visitor.go#L27-L37), [admission.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/pod-security-admission/admission/admission.go#L650-L661)), as kubeadm puts it in every static pod ([utils.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/util/staticpod/utils.go#L84-L89));
  - every container, since these fields exist only per container ([types.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/api/core/v1/types.go#L5104-L5222)): `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `readOnlyRootFilesystem: true`;
  - kube-apiserver's container adds `NET_BIND_SERVICE` back: its binary carries that file capability, and without it in the bounding set the kernel refuses the exec ([commoncap.c](https://github.com/torvalds/linux/blob/v7.3/security/commoncap.c#L620-L657)), as kubeadm's rootless mode and Kamaji's restricted guide add it ([utils_linux.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/cmd/kubeadm/app/util/staticpod/utils_linux.go#L108-L117), [pod-security-restricted.md](https://github.com/clastix/kamaji/blob/26.11.6-edge/docs/content/guides/pod-security-restricted.md?plain=1#L72-L80)).
- **No container writes its root filesystem, and no `emptyDir` is added for one**: the signer's and konnectivity's socket volumes and the copy's `rehearsal` volume are all a pod writes.
  The controller manager logs once per start that it cannot create its FlexVolume directory and goes on ([plugins.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/volume/plugins.go#L583-L587)), as it does as 65532 on a writable root.
- **The schema refuses the flags that would write to a read-only root** ([the reference](../api/controlplane.md#spec)): `cert-dir` for the controller manager and the scheduler, without which each keeps its self-signed serving certificate in memory ([serving.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/options/serving.go#L375-L412)); `enable-hostpath-provisioner` for the controller manager, whose provisioner creates each volume's directory under `/tmp` in its own container ([host_path.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/volume/hostpath/host_path.go#L298)); and `debug-socket-path` for kube-apiserver, since the only writable paths are Lodia's own mounts and the runtime's `/dev/shm` ([container_create.go](https://github.com/containerd/containerd/blob/v2.4.2/internal/cri/server/container_create.go#L1151-L1163)), and on Lodia's mounts the debug socket removes what sits at its path and listens there ([debugsocket.go](https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/routes/debugsocket.go#L75-L83)), which would take the signer's or konnectivity-server's socket.
- **etcd-druid's pods, the members and its compaction and copy Jobs, keep etcd-druid's contexts**: etcd-druid v0.39.2 gives them no `drop: [ALL]` and no seccomp profile, the compaction Job no `runAsNonRoot` either, and the `Etcd` has no field for them, so Lodia mutates no other controller's pods and the gap waits on etcd-druid in `todo.md`.

## Why

- A tenant drives its API server: a URL webhook, an issuer, a request that panics a handler.
  As root, with containerd's default capabilities and a writable root, a flaw in it reaches the node with more than the process needs; as 65532 with nothing it writes but its sockets, it reaches what the restricted profile leaves to every pod.
- One user for every container keeps the signer's socket at 0600 and konnectivity's at 0770 to one owner that kube-apiserver reaches as itself.

## Rejected

- User namespaces (`hostUsers: false`) as a setting of the operator's configuration — kind does not run such pods ([kind#3436](https://github.com/kubernetes-sigs/kind/issues/3436)), so no CI job could cover it, and a pod fails to start on a node whose kernel or runtime lacks them.
- A user per tenant — it needs a range per namespace that Lodia does not own.
- An `emptyDir` for `/tmp` on every container — no component writes there with Lodia's flags, and a refused flag says why instead.

## Consequences

- kube-apiserver as 65532 runs in Go's secure mode, which prints no goroutine stacks on a fatal error or a `SIGQUIT`; panics its handlers catch are still logged.
  The added capability, and secure mode with it, go once every minor Lodia runs ships kube-apiserver without the file capability ([kubernetes#143393](https://github.com/kubernetes/kubernetes/pull/143393), `todo.md`).
- A tenant namespace cannot enforce `restricted` while etcd-druid's pods lack the fields; `baseline` admits every pod of a control plane.
- An ephemeral debug container in a control plane pod runs as 65532 under the pod's seccomp profile.
- On OpenShift the pods need an SCC that admits 65532 ([operations](../operations.md#pod-security)).

## Code

- `internal/controller/workloads/render.go` — `restricted`, called by `deployment` for the three Deployments; `rehearsalcopy.go` calls it on the copy.
- `api/v1alpha1/controlplane_types.go` — the rules that refuse `cert-dir`, `enable-hostpath-provisioner` and `debug-socket-path`.
- `.claude/rules/control-plane-pods.md` — the rule for a new container or pod.
