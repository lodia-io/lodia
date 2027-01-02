---
description: "Install Lodia with Helm: what the management cluster needs first, the chart, and how etcd is stored."
---

# Install Lodia

To try Lodia on one machine, [start on kind](../getting-started.md) instead.

## What the management cluster needs

- **Kubernetes 1.36 or newer**, with its default feature gates, and nothing in it but [what serves your clusters](../concepts/security.md#what-you-have-to-do).
  Lodia can read [every Secret](../concepts/security.md) there.
  One Lodia looks after the whole cluster.
  From 1.37 on, a change of etcd restarts no member that serves while another one is away, and [may then not end by itself](../operate/troubleshooting.md#etcds-first-member-is-made-again-and-again).
  On an older one it can, and that cluster's API stops, unless the feature gate `MaxUnavailableStatefulSet` is on.
- **Secrets encrypted at rest.**
  The keys of all your clusters are Secrets, so turn this on before the first one.
  EKS and GKE encrypt them, on AKS turn on KMS data encryption, and on a cluster of your own [configure it](https://kubernetes.io/docs/tasks/administer-cluster/encrypt-data/).
- **A network plugin that enforces NetworkPolicies**, both ways.
  On EKS, AKS and GKE Standard this is off until you turn it on, and Lodia cannot tell.
  Azure Network Policy Manager does not work with Lodia.
- **A StorageClass with a fast disk**, for etcd.
- **A bucket**, for [backups](backups.md).
  Lodia runs without one, but then a single etcd that loses its disk is a lost cluster.

For clusters behind a Gateway, [install that first](endpoints.md#gateway).

## Install the chart

On GKE, [make the namespace and its quota](#on-gke) first.

```sh
helm install lodia oci://ghcr.io/lodia-io/charts/lodia --version 0.1.0-alpha.9 \
  -n lodia-system --create-namespace --wait
```

Name the version: every release is a pre-release for now, and Helm skips those otherwise.
You can [verify it](verify.md) first.

The chart also installs [etcd-druid](https://gardener.github.io/etcd-druid/), which runs the etcds.
If you run it already, see [Configuration](../reference/configuration.md#etcd-druid).

The namespace cannot enforce Pod Security `restricted`, because of etcd-druid.
If your own policies deny traffic there, let Lodia reach the DNS, the API of the management cluster, your buckets, and every cluster's pods and endpoint.

### A build of `main`

Each change is also published once it is merged and tested, so you can try it before its release:

```sh
helm upgrade --install lodia oci://ghcr.io/lodia-io/charts-dev/lodia --devel \
  -n lodia-system --create-namespace --wait
```

`--devel` takes the newest build.
`helm list -n lodia-system` shows which one that was, such as `0.0.0-20261219143726-b4542c84060c`: the time of the change and its commit.
To stay with a build, name it with `--version` instead.

Use these builds for trying things out only.
They get no fixes, and the next release may not take over the clusters that they made.

### On GKE

GKE allows critical pods, such as Lodia's, only in a namespace with a quota for them.
Create both before the chart:

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: lodia-system
---
apiVersion: v1
kind: ResourceQuota
metadata:
  name: critical-pods
  namespace: lodia-system
spec:
  hard:
    pods: "10"
  scopeSelector:
    matchExpressions:
    - scopeName: PriorityClass
      operator: In
      values: [system-cluster-critical]
```

## Say how etcd is stored

Every cluster gets an etcd, built by a `DatastoreClass`.
Make a default one:

```yaml
apiVersion: lodia.io/v1alpha1
kind: DatastoreClass
metadata:
  name: default
  annotations:
    lodia.io/is-default-class: "true"
spec:
  storage:
    storageClassName: fast-ssd
    size: 20Gi
```

`storageClassName` names one of your StorageClasses; left out, the cluster's default one is used.
The disk has to be at least three times etcd's quota, which is 4 GiB by default, and 4 GiB more.
Choose the size with care: a later change of `size` or `storageClassName` applies to new clusters only.
A change of `etcd`, `placement` or `backup` restarts the etcd of every cluster on the class, each in its [maintenance window](../guides/upgrade-kubernetes.md#maintenance-windows).
Only `region` and `secretRef` do not.

Now [add a bucket](backups.md), and [create a cluster](../guides/create.md).

## Uninstall

`helm uninstall` takes Lodia away and leaves the CRDs and your clusters.
The clusters go on running, but nothing renews their certificates, and nothing guards them against an accidental deletion.
The tokens of [components](../guides/access.md#for-a-component) end within a week.
With the chart go the public keys for [workload identity](../guides/workload-identity.md), so pods lose their roles in the clouds.

To be rid of the clusters, too, [delete them](../guides/delete.md) first: without Lodia a deletion never ends.
