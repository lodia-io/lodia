---
description: "Upgrade the Kubernetes version of a hosted control plane without losing requests, with maintenance windows and automatic patches."
---

# Upgrade Kubernetes

Set a newer version in the `ControlPlane`:

```sh
kubectl -n team-a patch controlplane prod-eu --type merge \
  -p '{"spec":{"version":"v1.38.0"}}'
```

The upgrade is done when `status.kubernetes.version` shows the new version:

```sh
kubectl -n team-a wait controlplane/prod-eu --timeout=30m \
  --for=jsonpath='{.status.kubernetes.version}'=v1.38.0
```

`kubectl get controlplanes` shows the version that you asked for, and not yet the one that runs.

## What Lodia does

For a new minor version:

1. It starts a copy of the API server at the new version and checks that the copy can list your objects, [with a few exceptions](../concepts/rehearsed-upgrades.md#what-the-copy-cannot-find).
   Your cluster is not touched yet.
2. It takes a `Backup`.
   Without a [bucket](../install/backups.md) it goes on without one, and then there is no way back.
3. It replaces the API server, then the controller manager and the scheduler.
4. It updates kube-proxy, CoreDNS and the konnectivity agents.

A patch version goes straight to step 3.
If you skip minor versions, Lodia goes through each of them in turn.

## Upgrade the nodes

Nodes are yours, and Lodia never touches them.
Upgrade them at your own pace: a node may be up to three minor versions behind its control plane.
Lodia does not start an upgrade that would leave one further behind.

## Maintenance windows

An edit of `spec` starts at once, whatever the hour.
These changes, which Lodia starts by itself, wait for the cluster's window:

- a new release of Lodia;
- a change of the `DatastoreClass` or of the chart's values;
- a patch version, if you let Lodia take them.

The renewal of certificates does not wait.
About every eight months it restarts etcd, and a single one takes the API with it for 20 seconds.
With konnectivity before v0.37.3, as on Kubernetes 1.35 and 1.36, the API server restarts, too.

```yaml
spec:
  maintenance:
    timeWindow: {begin: "02:00", end: "04:00", timeZone: Europe/Kyiv}
    autoUpdate:
      kubernetesVersion: true
```

A change starts inside the window and may end after it.
Without a window it starts at any time, and without `timeZone` the hours are UTC.
[To start it now](../install/upgrade.md#how-it-reaches-your-clusters), annotate the cluster.

`autoUpdate` moves the cluster to the newest patch that your release of Lodia knows.
`spec.version` stays as you wrote it, and the cluster goes back to it when you turn `autoUpdate` off.

## If the upgrade stops

The message of the `Progressing` condition says why:

```sh
kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.conditions[?(@.type=="Progressing")].message}'
```

A common cause is a feature gate or a flag that the new version no longer has.
Remove it from `spec`, and Lodia tries again.
For anything else, see [An upgrade is stuck](../runbooks/stuck-upgrade.md).

## Go back

You can return to an older patch: turn automatic patches off and set it in `spec.version`.

You can give up a new minor version before step 3, while nothing has changed in the cluster: set `spec.version` to what `status.kubernetes.version` shows.
A `Backup` from step 2 stays until [you delete it](backup.md#delete-a-backup).

From step 3 on, Lodia takes no minor version older than the one that it moves to.
[Replace the cluster](replace.md) with the `Backup` from step 2 instead.
