---
description: "How hosted control planes are isolated from each other: who is trusted, what you have to do, and what Lodia does by itself."
---

# Security

## Who is trusted

| Who | Trusted with |
|---|---|
| The platform's administrators | the management cluster, and so every cluster |
| Lodia and etcd-druid | every Secret of the management cluster |
| A cluster's administrator | their own cluster, and nothing outside it |

A cluster's administrator may be a stranger, and Lodia treats them as one.
It limits what it reads from a cluster, and gives a cluster no way into the management cluster.

## What you have to do

- **Run nothing else in the management cluster but what serves its clusters,** such as Cluster API, or a cluster's cloud controller with [a credential of its own](../guides/access.md#for-a-component).
  Lodia and etcd-druid can read every Secret in it.
- **Keep Lodia's namespace for Lodia alone.**
  A pod that someone else starts there can get past the network policy of every etcd.
  Then only the client certificate stands in its way.
- **Let no tenant write Lodia's objects.**
  A `ControlPlane` names backups, buckets and addresses of the platform.
  For self-service, put an API of your own in front.
- **Give nobody the Secrets of a cluster's namespace.**
  They hold its CA keys and the credentials of the bucket, which read and delete the snapshots of every cluster on the same `DatastoreClass`.
  Whoever may start a pod in that namespace can mount every one of them.
  [Automation](../guides/access.md) gets one Secret by name.
- **Grant a component's Secret as you would `cluster-admin`.**
  Whoever may write a `ComponentCredential` and `get` its Secret is `cluster-admin` of that cluster.
  Cluster API's copy, `<cluster>-kubeconfig`, is such a Secret.
- **Make a `DatastoreClass` for each group of tenants** that must not reach each other's snapshots, with a bucket or credentials of its own.
- **Encrypt Secrets at rest** in the management cluster.
  Every cluster's keys are Secrets there.
- **Guard the bucket.**
  In a snapshot only Secrets are encrypted, and everything else can be read.
  A pod that [rehearses a restore](rehearsed-restores.md) holds its credentials, and a copy of the cluster's data on its node's disk, for an hour at most.
  The one that each cluster has once a day also holds a client certificate of its etcd.

## What Lodia does

- Every pod of a control plane may reach only what it needs, and only the pods that need it may reach it.
  The API server alone is open to everybody, since it is the endpoint.
- Its containers run without root, on a read-only disk.
  etcd's pods are an exception for now, so a namespace can enforce Pod Security `baseline` but not `restricted`.
- The admin kubeconfig is not in `system:masters`.
  Its power is an ordinary role binding, and a [rotation](../guides/rotate-credentials.md) ends every copy of it.
- People get [kubeconfigs that expire](../guides/access.md).
- Secrets are encrypted in each cluster's etcd, with a key that never goes into the bucket.
  Only `encryption.provider: identity` turns that off.
- Without signing in, one can read a cluster's address, its CA and whether it is healthy, and nothing else.
- Inside a cluster, Lodia is the user `lodia:operator`, an administrator.
- Deleting a cluster, a usable `Backup` or their CRDs [needs a confirmation](../guides/delete.md).
  That stops a wrong selector, not a person who means it.
