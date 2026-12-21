---
description: "The six controllers of the Lodia operator, what each does for a hosted control plane, and the conditions it reports."
---

# Controllers

Lodia is one operator with six controllers.
All six work on the same `ControlPlane`: each does one part and reports it in conditions of its own.

| Controller | Looks after | Reports |
|---|---|---|
| PKI | certificates, keys and kubeconfigs, and the [tokens of components](../guides/access.md#for-a-component) | `CertificatesReady`, `CAValidityAcceptable` |
| Datastore | etcd, its backups and [whether they restore](rehearsed-restores.md) | `DatastoreReady`, `BackupReady` |
| Workloads | the API server, the controller manager, the scheduler, and how they are reached | `APIServerReady`, `RoutesReady` or `LoadBalancerReady`, `Rehearsed` |
| Tenant | what is inside the cluster: the rights of Lodia and the administrators, kube-proxy, CoreDNS, the agents, the rules that `kubeadm join` needs | `AccessReady`, `AddonsApplied`, `AddonsAvailable` |
| Health | whether the API answers, and whether the nodes do | `Reachable`, `ControllersLeading`, `ControllerManagerHeld` |
| Lifecycle | versions, windows and upgrades | `Progressing`, `Ready` |

They never call each other.
A controller waits until the conditions it needs are true, does its part, and sets its own:

```mermaid
flowchart LR
  C["CertificatesReady"] --> D["DatastoreReady"] --> S["APIServerReady"] --> A["AccessReady"] --> N["AddonsApplied"] --> R["Ready"]
```

So a failure stays where it happened.
When etcd is down, for example, certificates are still renewed.

## Where to look first

`Ready` is true once everything a cluster needs is true.
When it is not, its message names the first condition that fails, and that condition's message says why:

```sh
kubectl -n team-a describe controlplane prod-eu
```

[Conditions](../reference/conditions.md) lists them all.
