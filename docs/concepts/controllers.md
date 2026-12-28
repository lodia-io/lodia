---
description: "The three controllers of the Lodia operator, what each does for a hosted control plane, and the conditions it reports."
---

# Controllers

Lodia is one operator with three controllers.
All three work on the same `ControlPlane`: each does one part and reports it in conditions of its own.

| Controller | Looks after | Reports |
|---|---|---|
| Control plane | certificates, keys and kubeconfigs, those [of components](../guides/access.md#for-a-component) too; etcd, its backups and [whether they restore](rehearsed-restores.md); the API server, the controller manager, the scheduler, and how they are reached; upgrades | `CertificatesReady`, `CAValidityAcceptable`, `DatastoreReady`, `BackupReady`, `APIServerReady`, `RoutesReady` or `LoadBalancerReady`, `Rehearsed`, `Progressing`, `Ready` |
| Tenant | what is inside the cluster: the rights of Lodia and the administrators, kube-proxy, CoreDNS, the agents, the rules that `kubeadm join` needs | `AccessReady`, `AddonsApplied`, `AddonsAvailable` |
| Health | whether the API answers, and whether the nodes do | `Reachable`, `ControllersLeading`, `ControllerManagerHeld` |

Of these, rehearsals, backups, the recovery of [a full etcd](etcd.md#space) and the credentials that you ask for have workers of their own, so a long one holds up nothing else.

The controllers never call each other.
A controller waits until the conditions it needs are true, does its part, and sets its own.
A new cluster comes up in this order:

```mermaid
flowchart LR
  C["CertificatesReady"] --> D["DatastoreReady"] --> S["APIServerReady"] --> A["AccessReady"] --> N["AddonsApplied"] --> R["Ready"]
```

So a failure stays where it happened.
When etcd is down, for example, certificates are still renewed, and an edit still goes out: the new API server starts once etcd is back.

## Where to look first

`Ready` is true once everything a cluster needs is true.
When it is not, its message names the first condition that fails, and that condition's message says why:

```sh
kubectl -n team-a describe controlplane prod-eu
```

[Conditions](../reference/conditions.md) lists them all.
