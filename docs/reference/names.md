---
description: "The names, labels, annotations, containers, Secrets and Services of a hosted control plane that your own tools may rely on."
---

# Names and labels

What your own tools may rely on.
`<cluster>` is the name of the `ControlPlane`.

Do not edit what Lodia makes: it puts every field that it sets back.
Labels and annotations of your own stay.

## Annotations that you set

| Annotation | On | What it does |
|---|---|---|
| `lodia.io/deletion-confirmed: "true"` | a `ControlPlane`, a `Backup`, the CRDs of both | [allows its deletion](../guides/delete.md) |
| `lodia.io/keep-snapshots: "true"` | a `ControlPlane`, a `Backup` | keeps its snapshots in the bucket when it is deleted |
| `lodia.io/maintain-requested-at` | a `ControlPlane` | [makes the waiting changes now](../install/upgrade.md); every new value works once |
| `lodia.io/is-default-class: "true"` | a `DatastoreClass` | makes it the class of clusters that name none; set it on exactly one |

## Labels to select by

| Label | On |
|---|---|
| `lodia.io/control-plane: <cluster>` | everything that Lodia makes for a cluster, and etcd's pods |
| `app.kubernetes.io/name` | a cluster's pods and Deployments, by component, below |
| `lodia.io/control-plane-uid` | etcd's volumes, with the UID of the cluster they belong to |
| `app.kubernetes.io/managed-by: lodia` | everything that Lodia makes inside a cluster |

| `app.kubernetes.io/name` | Constant in `api/v1alpha1` | Pods |
|---|---|---|
| `kube-apiserver` | `APIServerComponent` | the API server |
| `kube-controller-manager` | `ControllerManagerComponent` | the controller manager |
| `kube-scheduler` | `SchedulerComponent` | the scheduler |
| `rehearsal` | `RehearsalComponent` | the copy that [rehearses an upgrade](../concepts/rehearsed-upgrades.md), and the pods of a Job that [rehearses a restore](../concepts/rehearsed-restores.md) |

## Containers

A log collector may rely on the names of these containers: `kube-apiserver`, `kube-controller-manager`, `kube-scheduler` and `audit`.
The names of the others may change.

## Secrets

In the namespace of the cluster.
Keep these names free: Lodia stops at a Secret of such a name that is not the cluster's own, but takes over the last two where nobody owns them.

| Secret | Keys | What it is |
|---|---|---|
| `<cluster>-ca-bundle` | `ca.crt` | the CA of the cluster's API, and during a rotation the old one, too |
| `<cluster>-cakey-…`, `<cluster>-kubelet-signer`, `<cluster>-sa-keys`, `<cluster>-encryption-config` | | the keys of the cluster: [keep a copy](../operate/ca-keys.md) |
| `<cluster>-client-ca` | `ca.crt` | the CAs of everybody who signs in with a certificate |
| `<cluster>-etcd-backup` | as in the class | the credentials of the bucket |
| `<cluster>.<component>.kubeconfig` | `kubeconfig`, `value`, `token`, `ca.crt` | a component's credential |

The rest are certificates and kubeconfigs of the components.
Lodia makes them again if they are lost, but leave `<cluster>-etcd-…` alone: an etcd that restarts without them does not start.

## Services

| Service | Port | For |
|---|---|---|
| `<cluster>-kube-apiserver` | 443 | the API, also from inside the management cluster |
| `<cluster>-konnectivity` | 8132 | the agents on the nodes |

## Users and groups inside a cluster

| Who | User | Group |
|---|---|---|
| a `KubeconfigRequest` | `lodia:user:<username>` | `lodia:cluster-admins` with `ClusterAdmin` |
| a `KubeconfigRequest` for `View` | `lodia:viewer:<username>` | `lodia:viewers` |
| Lodia | `lodia:operator` | |
| Lodia, only while it sets up its own rights | `lodia:bootstrap` | `system:masters` |
| a `ComponentCredential` | `system:serviceaccount:kube-system:lodia-<component>`, bound by `lodia:component:<component>` with `ClusterAdmin` | `system:serviceaccounts`, `system:serviceaccounts:kube-system` |

## Lodia's own marks

Leave these alone, and do not copy them to another object:

| On | Annotations, labels and finalizers |
|---|---|
| a `ControlPlane` | the finalizer `lodia.io/datastore` |
| a `Backup` | the finalizer `lodia.io/restore-source`; `lodia.io/restores`, `lodia.io/sealed-uid` |
| a `ComponentCredential` | the finalizer `lodia.io/component-credential` |
| the Pod that rehearses an upgrade | `lodia.io/rehearsal-version`, `lodia.io/rehearsal-generation` |
| the Job that rehearses a restore, `backup-<UID>` of a `Backup` and `<cluster>-rehearsal-<minute>` of a cluster | the label `lodia.io/rehearsal`, also on its pods; `lodia.io/rehearsal-answer`, `lodia.io/rehearsal-answered`, `lodia.io/rehearsal-words`, `lodia.io/rehearsal-resumed`, and of a cluster's also `lodia.io/rehearsal-place`, `lodia.io/rehearsal-template`, `lodia.io/rehearsal-marked`, `lodia.io/rehearsal-revision`, `lodia.io/rehearsal-credentials` |
| an `Etcd` and its volumes | `lodia.io/datastore-class`, `lodia.io/datastore-class-generation`, `lodia.io/datastore-class-uid`, `lodia.io/etcd-formed`, `lodia.io/etcd-reconcile-requested`, `lodia.io/operator-revision` |
| the StatefulSet `<cluster>-etcd`, its pods and its claims | `lodia.io/etcd-birth`, `lodia.io/etcd-members`, `lodia.io/etcd-formed`, `lodia.io/etcd-born`, `lodia.io/etcd-seeding`, `lodia.io/etcd-says`, on a pod `lodia.io/etcd-start`, and on a claim `lodia.io/etcd-data` |
| Deployments and their pods | `lodia.io/operator-revision`, `lodia.io/restart-hash`, `lodia.io/member-restore-detection-time`, `lodia.io/restart-time`, `lodia.io/secret-times` |
| Secrets | `lodia.io/restart-time`, `lodia.io/token-renewal-time`, `lodia.io/signing-key-id` |
| `<cluster>-etcd-backup` | the finalizer `lodia.io/datastore` |
| `<backup>.encryption-config` | the finalizer `lodia.io/restore-source` |
| `<cluster>-encryption-config` of a cluster from a `Backup` | the label `lodia.io/backup-uid` |
| the ConfigMaps of [public issuers](../guides/workload-identity.md), in `lodia-discovery` | the labels `lodia.io/control-plane-namespace`, `lodia.io/control-plane-uid`; `lodia.io/key-ids` |
| inside a cluster, the pods of kube-proxy and of the konnectivity agents | `lodia.io/config-hash` |
