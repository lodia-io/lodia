# `EventRateLimit` and `PodSecurity` have fields of their own, and `kube-system` is always exempt

Decided 2026-12-26.

## Decision

- **`spec.apiServer.admission` configures two admission plugins of kube-apiserver**, `EventRateLimit` and `PodSecurity`.
  The fields are upstream's, all of them, and only the spelling changes: `enforce-version` is `enforceVersion`.
- **Off unless set.**
  Without the field there is no file and no flag, and the operator has no default of its own.
  `eventRateLimit` turns its plugin on, and `PodSecurity` is [on already](https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubeapiserver/options/plugins.go#L166-L197).
- **`podSecurity` exempts `kube-system`, whether its owner names it or not.**
- **What the object says is what runs.**
  The API server writes upstream's `privileged` and `latest` into it.
  The schema refuses what kube-apiserver does not load, and what it ignores without a word, such as `cacheSize` on `Server`.
- **`extraArgs` cannot contradict the field**, and refuses `admission-control-config-file`.

## Why

- Both plugins read only a file, and the pod holds none of the owner's.
- Platforms ask for these two first.
  NVIDIA's DPF limits the Events of [each hosted cluster](https://github.com/NVIDIA/doca-platform/blob/75d3864588feb6e5c7616c630e18a5e11d482076/internal/clustermanager/kamaji/handler.go#L1060-L1078) by namespace and user.
  kubespray has [variables for the same two](https://github.com/kubernetes-sigs/kubespray/blob/0483b8a10c56d6b09c08c03a76d43246f28d1b0d/roles/kubernetes/control-plane/defaults/main/main.yml#L121-L140).
- kube-proxy is privileged and on the node's network, so an `enforce` that held `kube-system` would take the network from every new node.
  Talos ([admission_control.go](https://github.com/siderolabs/talos/blob/af2170e93096ba14fb1fcdf64380cac5b28d01cd/pkg/machinery/config/types/k8s/admission_control.go#L91-L95)), RKE2 ([psa.go](https://github.com/rancher/rke2/blob/936c0c25b2f41728bb420e9833fca71f96faa710/pkg/rke2/psa.go#L54-L57)) and kubespray exempt it, too.
- kube-apiserver checks both configurations by their own fields alone, so a schema can do the same, and a wrong one never stops an API server.

## `EventRateLimit` is a brake and no guard

- It counts the Events [of the core group](https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/eventratelimit/admission.go#L88) alone, by the group that [a request names](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/endpoints/installer.go#L258-L286).
  A client that writes through `events.k8s.io` passes.
- Each API server [counts in its own memory](https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/eventratelimit/limitenforcer.go#L35-L75).
- client-go [drops](https://github.com/kubernetes/client-go/blob/v0.38.0/tools/record/event.go#L361-L366) an Event that is refused.

So it stops a controller that repeats itself, not somebody who means harm.

## Rejected

- **A label on `kube-system`:** a tenant's administrator can take it off.
- **`kube-system` as a default that an owner can take away:** without its pods a cluster has no network.
- **The whole file as text, or from a ConfigMap:** the schema could not check it.
- **A default for tenants that set nothing:** a second place for what the `ControlPlane` holds.

## Consequences

- A label on `kube-system` no longer counts while `podSecurity` is set, and the API server [warns](https://github.com/kubernetes/pod-security-admission/blob/v0.38.0/admission/admission.go#L775-L811) whoever sets one that differs from the defaults.
- An edit replaces the API servers, which load the file once.
- The file has one of two names, `<name>-admission-config` with limits and `<name>-pod-security-config` without.
  kube-apiserver does not start with `EventRateLimit` on and [no limits](https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/eventratelimit/apis/eventratelimit/validation/validation.go#L36-L38).
  Under one name, taking the limits away would leave a pod of the older template unable to restart.
  Each goes once no pod mounts it.
- At most 32 names of each kind are exempt, and `cacheSize` ends at 65,536, which bounds the memory.
- The rehearsal of a minor step loads the same file.

## Code

- `api/v1alpha1/admission_types.go` — the fields and their rules; those on the plugins' flags are in `controlplane_types.go`.
  `test/api/admissionconfig_test.go` holds them to the loaders of each minor, from the modules in `test/admissionconfig/`.
- `internal/admissionconfig` — the file.
- `internal/controller/workloads/render.go` — its ConfigMap, the flags and the hash.
- `test/e2e/admission_test.go` — both plugins in the tenant of `TestAuditOnKind`.
