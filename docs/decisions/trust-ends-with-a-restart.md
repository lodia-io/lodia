# One time restarts a component for a Secret, and trust in what left the client bundle ends with it

Decided 2026-12-10.

## Decision

[The builder](one-controller-builds-a-control-plane.md) puts a time on each Secret that a component has to restart for, as the annotation `lodia.io/restart-time`, in the same write as the content:

| Secret | It gets a new time | What restarts |
|---|---|---|
| `<cp>-client-ca` | when a certificate that still counts leaves it | the API server |
| `<cp>-etcd-ca`, `<cp>-front-proxy-ca` | when a CA leaves it, or a new one has no link | the API server |
| `<cp>-sa-keys` | when [a key leaves](the-serviceaccount-key-in-three-steps.md) | the API server |
| `<cp>-tunnel-ca` | when a CA leaves it | the API server |
| `<cp>-konnectivity-server` | with every change | the API server, where konnectivity is older than v0.37.3 |
| `<cp>-ca-bundle` | with every change | the controller manager |
| `<cp>-apiserver-serving` | when [a CA without a link](the-cluster-ca-waits-for-no-node.md) takes it over | the API server, and the scheduler before 1.36 |

A new time is later than each that the ControlPlane's Secrets and pod templates carry.

The builder copies the newest time of a component's Secrets into its pod template.
That restarts every replica at once, also outside the window and while a release waits, unless [something delays it](upgrades-and-maintenance-windows.md#consequences).

`status.components.<component>.restartTime` has the time once no older pod is left.

For the bundles of the client CA and the front proxy one more step follows: Tenant writes them into the tenant's ConfigMap `kube-system/extension-apiserver-authentication`, as `client-ca-file` and `requestheader-client-ca-file`.
Tenant waits while an edit of `spec` is not taken up, and the rotation with it.
Tenant then reports the later of their times in `status.addons.trustTime`, and a rotation is `Completed` once that is not before its Secret's.

## Why

- A component reads three of the eight only when it starts.
  An API server waits for [three bundles of CAs](an-api-server-waits-for-etcd.md) and [its keys](tokens-signed-by-a-sidecar.md), and a controller manager for [its bundle](the-cluster-ca-waits-for-no-node.md#why).
- The API server loads a changed client CA bundle by itself, and refuses the next request.
  But it checks a certificate only when a request begins ([x509.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L147-L203)), and a `watch` or an `exec` runs on until the replica that serves it stops.
- The tenant's extension API servers learn from that ConfigMap whom to trust.
  kube-apiserver only adds to it, and drops nothing but what has expired ([cluster_authentication_trust_controller.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/controller/clusterauthenticationtrust/cluster_authentication_trust_controller.go#L382-L446)).
  So an old CA would stay trusted there for years, and a replica with the old bundle would put it back.
- The clocks of two replicas can differ.
  A time behind the last one would restart nothing, and the restart before it would pass for this one.

## Rejected

- **A hash of the Secret in the pod template**, as for a ConfigMap: of two nobody can tell the newer, so no status could say that a restart is over.
  The client CA bundle's would also restart the API server for every routine renewal.

## Consequences

- A pod template never takes an earlier restart time.
  But an older copy of a bundle or of the keys, put back, restarts its component once, which waits for that copy.
- **What counts is a root, expired or not, and any other certificate that has not expired.**
  A request CA that Lodia itself replaced does not count: it leaves 25 hours later, when nothing it signed is valid.
  So the routine renewal of a kubelet signer or the request CA restarts nothing.
  The end of a requested rotation always counts, and so does a lost bundle, since nobody can tell what it held.
- **Each certificate in the bundle is trusted by itself**, a root or not ([dynamic_cafile_content.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_cafile_content.go#L269-L281), [verify.go](https://github.com/golang/go/blob/go1.27.4/src/crypto/x509/verify.go#L742-L791)).
  A kubelet signer that stays there is trusted without its CA.
- Tenant compares those files with the bundles on every pass, so what somebody else adds goes.
- An etcd member back from a snapshot has lost Tenant's writes, so Tenant passes at once when the API server has restarted for the restore.
- A policy of the tenant's can refuse the write.
  `AccessReady` then stays true with the reason `Refused`, and the rotation waits until a later pass succeeds.

## Code

- `internal/controller/pki/secrets.go` — `timed`, the Secrets, and `restartTime` and `reduces`, when each gets a new one, held by `trustreduction_test.go`.
- `internal/controller/workloads/render.go` — `restartsFor`, who restarts for which, and `restartTimes` in `workloads.go`, the restart, held by `clienttrust_test.go`.
- `internal/controller/tenant/trust.go` — the tenant's ConfigMap, held by `trust_test.go`.
- `internal/controller/pki/rotation.go` — `tenantFollows`, the end of a rotation, held by `rotation_internal_test.go`.
