# Each control plane component runs in its own Deployment; etcd in its own StatefulSet

Decided 2026-10-25.
Built, with high availability.

## Decision

A tenant namespace holds:

| workload | containers | replicas: single | replicas: HA | notes |
|---|---|---|---|---|
| Deployment `<name>-kube-apiserver` | `kube-apiserver`, `konnectivity-server`, `lodia-signer`, in `gateway` mode `lodia-tunnel`, the init container `konnectivity-gate`, and with audit the sidecar `audit` | 1 | 2 | the sidecars talk to the API server over Unix sockets, `lodia-tunnel` dials it on loopback, and the copier reads the audit log it writes to an `emptyDir`, so they share its pod, and the gate holds the API server's start until konnectivity-server holds the agents; one PodDisruptionBudget, spread across nodes (or zones) |
| Deployment `<name>-kube-controller-manager` | `kube-controller-manager` | 1 | 2 | leader election; reaches the API through the namespace Service |
| Deployment `<name>-kube-scheduler` | `kube-scheduler` | 1 | 2 | leader election; same path to the API |
| etcd (a `StatefulSet` managed by etcd-druid) | `etcd`, `backup-restore` | 1 | 3 | own CA, quota, continuous snapshots to object storage |

Four pods for a single control plane, nine for a highly available one.
Each Deployment has its own readiness: the API server on `/readyz`, the two controllers on their secure health endpoints; none waits on another Deployment through init containers, and the API server's gate waits only on the konnectivity-server beside it and the tenant's agents.

```mermaid
flowchart TB
  subgraph ns["namespace team-a · ControlPlane prod-eu · HA"]
    direction LR
    subgraph kas["Deployment kube-apiserver ×2"]
      a1["kube-apiserver :6443"] ---|UDS| k1["konnectivity-server :8132"]
    end
    kcm["Deployment kube-controller-manager ×2<br/>leader election"]
    sch["Deployment kube-scheduler ×2<br/>leader election"]
    etcd[("etcd ×3<br/>+ backup-restore")]
    svc["Service kube-apiserver :443→6443"]
    kcm --> svc
    sch --> svc
    svc --> a1
    a1 -->|mTLS :2379| etcd
  end
```

## Why

- A change to one component should roll only that component.
  With separate Deployments, a controller-manager flag, a scheduler profile or a renewed controller certificate restarts one pod with a leader election failover and leaves the API server alone; the API server rolls only for its own changes.
- A rolling update of the API server with two replicas and a PDB keeps the API up during upgrades; with every component in one pod, the smallest change restarts the API server too.
- The API server reloads its serving certificate and client CA from disk, so a routine certificate renewal is no rollout at all once nothing else lives in its pod.
- This is the shape Gardener and HyperShift use for their hosted control planes ([Gardener](https://github.com/gardener/gardener/blob/master/docs/development/high-availability-of-components.md), [HyperShift](https://github.com/openshift/hypershift/blob/main/ARCHITECTURE.md)).

## Rejected

- One pod with every component — fewest pods, simplest wiring, but one rollout for any change and no independent scaling.
- konnectivity-server as its own Deployment — the API server reaches it over a Unix socket (the egress selector's `UDS` transport); a separate pod would need TCP with its own TLS and one more hop.
- Three API server replicas in HA by default — two already give zero-downtime rollouts and node-failure tolerance; the third is memory for nothing unless load asks for it (`spec.apiServer.replicas` can raise it).

## Consequences

- Secrets and ConfigMaps whose change requires a restart are hashed into the pod template of the component that mounts them, and only that component rolls: for the API server the etcd CA, the konnectivity server's certificate, the egress selector, the authentication configuration without its JWT authenticators and the audit policy ([audit](audit.md)); for the controller manager the cluster CA bundle; for the scheduler its configuration file ([scheduler-configuration](scheduler-configuration.md)).
  Files that are reloaded are not hashed: serving certificates, client CA bundles, the kubelet client certificate, the front-proxy client certificate, the encryption configuration, the JWT authenticators ([structured-authentication](structured-authentication.md)), the certificates the controller manager's, the scheduler's and konnectivity-server's kubeconfigs reference, which client-go reloads in all three ([staged-credential-rotation](staged-credential-rotation.md)), and the ServiceAccount keys behind the signer sidecar.
  A reload does not end the requests the API server authenticated under a certificate that has left the client CA bundle, so a reduction of that bundle rolls the API server through PKI's stamp `lodia.io/client-trust-reduction-time` on `<cp>-client-ca` rather than a hash ([staged-credential-rotation](staged-credential-rotation.md), [upgrades-and-maintenance-windows](upgrades-and-maintenance-windows.md)).
  A Secret's hash is PKI's annotation `lodia.io/data-hash` on it, so Workloads reads the metadata of the Secrets it mounts and never their keys.

## Code

- `internal/controller/workloads` — `render.go` renders the three Deployments, their restart hashes and a NetworkPolicy for each; `workloads.go` applies them once the certificates and the datastore are ready and reports `APIServerReady`.
  `test/e2e/workloads_test.go` runs a tenant API server on kind.
- With `highAvailability`, `render.go` sets the replicas, the topology spread and a PodDisruptionBudget per Deployment, and `workloads.go` deletes the budgets once `highAvailability` is gone.
  `workloads_test.go` holds a single and a highly available `ControlPlane`.
