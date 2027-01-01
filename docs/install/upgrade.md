---
description: "Upgrade the Lodia operator: how a release reaches the clusters in their maintenance windows, and what to do when one breaks them."
---

# Upgrade Lodia

Read the [release notes](https://github.com/lodia-io/lodia/releases) first: `Before you upgrade` says what you have to change.

If the release brings a newer etcd-druid, apply its CRDs, since Helm installs those of a dependency only once:

```sh
dir=$(mktemp -d)
helm pull oci://europe-docker.pkg.dev/gardener-project/releases/charts/gardener/etcd-druid \
  --version <its version> --untar --untardir "$dir"
kubectl apply --server-side --force-conflicts -f "$dir/etcd-druid/crds"
```

Then upgrade the chart, which updates Lodia's CRDs and the operator:

```sh
helm upgrade lodia oci://ghcr.io/lodia-io/charts/lodia --version 0.1.0-alpha.9 \
  -n lodia-system --wait
```

Name the version: every release is a pre-release for now, and Helm skips those otherwise.
If the command times out, the old pods go on.
The log of the new one says why, such as a value that the release no longer knows.

## How it reaches your clusters

A new release does not restart every cluster at once.
Each cluster moves to it in its own [maintenance window](../guides/upgrade-kubernetes.md#maintenance-windows), five at a time.
A cluster without a window moves when its turn comes.
One that lacks a member of its etcd waits until that is back, and one whose new pods do not start waits until they do.
One with a single etcd waits while its bucket fails, since that etcd starts only while the bucket answers: [mend the bucket](../operate/alerts.md#lodiabackupnotready).
New network rules for that etcd do not wait.
Where another part of the release is the mend, such as an image or more memory, annotate the cluster as below.

Each cluster holds its place until its pods have rolled, and 30 seconds more.
So 1,000 clusters take two hours or more.
`fleet.maxConcurrentRollouts` in the [chart's values](../reference/configuration.md) sets how many move at once.

An edit of a cluster's `spec` moves that cluster at once.
So does this, once the change is there to be made:

```sh
kubectl -n team-a annotate controlplane prod-eu --overwrite \
  lodia.io/maintain-requested-at="$(date -u +%FT%TZ)"
```

While a member of its etcd is away, either can stop the cluster's API if the management cluster is [older than 1.37](README.md#what-the-management-cluster-needs).
On a newer one it may [not end by itself](../operate/troubleshooting.md#etcds-first-member-is-made-again-and-again).
While the bucket of a single etcd fails, either can stop the API until the bucket answers.

`Progressing` says what a cluster waits for, and the dashboard `Lodia / Fleet` shows how far the release has come.

A release restarts only the pods that it changes.
A new `lodia-signer` image restarts the API server.
A newer etcd-druid usually restarts each cluster's etcd, and a cluster with a single etcd has no API for about 20 seconds.
A new `lodia-exec` image restarts the API server, the controller manager, the scheduler and, where there is one, [the proxy on every node](../concepts/networking.md#from-a-pod-to-the-api).
That ends the connections of the cluster's pods to their API, and they connect again.

## When a release breaks clusters

A cluster that does not become `Ready` again keeps its place.
So after five failures the rest are left alone, and the alert [`LodiaMaintenanceHalted`](../operate/alerts.md#lodiamaintenancehalted) fires.

Install a fixed release, or go back to the old one with `helm rollback`.
The clusters that hold a place take it at once.
One that holds none waits until you annotate it: one that you moved yourself, by an edit or the annotation, or one that broke later.
