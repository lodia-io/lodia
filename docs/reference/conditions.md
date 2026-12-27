---
description: "Every condition and reason that Lodia reports for a hosted control plane, what it means, and what to do about it."
---

# Conditions

Every part of a cluster reports in `status.conditions`, with a reason and a message that says why:

```sh
kubectl -n team-a get controlplane prod-eu -o jsonpath=\
'{range .status.conditions[*]}{.type}{"\t"}{.status}{"\t"}{.reason}{"\t"}{.message}{"\n"}{end}'
```

Each change of status or reason is also an event, which `kubectl describe` shows for an hour.
For older ones read [Lodia's log](../operate/troubleshooting.md).

After an edit, `Ready` speaks of your change once its `observedGeneration` equals `metadata.generation`.
`kubectl wait` checks that by itself.

## Ready

`Ready` is true while the cluster can be used.
It takes its reason from one of these that is wrong, and its message lists the others:

| Condition | True while |
|---|---|
| `CertificatesReady` | every certificate, key and kubeconfig is there and valid |
| `DatastoreReady` | etcd has its quorum and takes writes |
| `APIServerReady` | the API server, the controller manager and the scheduler each have a working pod |
| `AccessReady` | Lodia and the administrators have their rights inside the cluster |
| `RoutesReady` | the Gateway has taken the cluster's routes; only with `endpoint.gateway` |
| `LoadBalancerReady` | the load balancers have their addresses; only with `endpoint.loadBalancer` |
| `AddonsApplied` | everything that Lodia keeps inside the cluster is written there |
| `Reachable` | the endpoint answers |
| `ControllersLeading` | the controller manager and the scheduler are at work |

It covers neither the nodes nor these, so watch them too:

| Condition | True while |
|---|---|
| `AddonsAvailable` | the pods of kube-proxy, CoreDNS and Lodia's agents run; they need a node |
| `BackupReady` | snapshots arrive in the bucket, and [restore](../concepts/rehearsed-restores.md) |
| `CAValidityAcceptable` | no CA ends within a year |
| `ControllerManagerHeld` | Lodia has stopped the controller manager, because [most nodes are silent](../concepts/silent-nodes.md) |
| `Progressing` | something is being replaced; while it is false, its message says what waits or failed |
| `Rehearsed` | the last [rehearsal](../concepts/rehearsed-upgrades.md) of an upgrade went well |

A `Backup`, a `KubeconfigRequest` and a `CredentialRotation` have a `Ready` of their own, true once the work is done.
A `ComponentCredential`'s is true while its token works, as last seen.
A `Backup` being deleted with its copy has `CopyDeleted`; where the copy stays, `Ready`'s message names a cluster that still needs it.

## Reasons that several conditions share

| Reason | What it means, and what to do |
|---|---|
| `Ready` | It works. The message counts a copy that is down. |
| `Reconciling` | Lodia has not finished its first look. If this stays, read Lodia's log. |
| `LatestGenerationNotObserved` | Lodia is still taking up your last edit. If this stays, see the condition the message names. |
| `Paused` | `spec.paused` is true, so nothing changes. |
| `Deleting` | It is being deleted, and the message says [what that waits for](../guides/delete.md#when-the-deletion-hangs). |
| `Refused` | A quota, a policy or a webhook refuses an object; the message has the answer, and Lodia tries again. On `CopyDeleted` the message says what to mend. On a `ComponentCredential` Lodia may refuse the cluster's answer. |
| `RefusedBeforeHold` | A webhook allows no dry run, so Lodia cannot try a release. Give the webhook `sideEffects: None` or `NoneOnDryRun`. |
| `ObjectsControlledElsewhere` | Something else owns an object whose name Lodia needs. Delete it if nobody needs it; a deleted cluster's goes by itself. |
| `WaitingForEndpoint` | The cluster has no address yet: see `LoadBalancerReady` or `RoutesReady`. |
| `WaitingForCertificates` | See `CertificatesReady`. |
| `WaitingForDatastore` | See `DatastoreReady`. |
| `WaitingForAPIServer` | See `APIServerReady`. |
| `WaitingForAccess` | See `AccessReady`, or the message: the cluster's API does not answer Lodia, or a write to the management cluster fails. |
| `WaitingForTarget` | Lodia has not allowed the first start yet. If this stays, `Progressing` names a version this release does not run. |
| `WaitingForBackup` | The restore waits for its `Backup`. If there is none, or the message says so, create the cluster again from another. |
| `DatastoreClassNotFound` | The class does not exist, or none is marked as default. A running etcd goes on. |
| `SecretNotFound` | The Secret with the bucket's credentials is gone. Put it back. |
| `NoBackupStore` | etcd has [no bucket](../install/backups.md), so nothing is saved. |
| `RestoreFailed` | This `Backup` cannot be restored as it is. Do as the message says. |
| `CAMissing` | [A CA key is lost](../runbooks/ca-key.md), and nothing it signs is renewed. |
| `Failed` | A change stopped. Mend what the message quotes, and it goes on. A failed `Backup` stays failed: create another. |
| `Completed` | It is done. |
| `Issued` | It is valid. |
| `ControlPlaneNotFound` | The cluster this object names does not exist, or is not the one it was made for. |
| `PolicyNotEnforced` | Lodia's admission policies were missing or only seconds old. Create the object again. |

## CertificatesReady and CAValidityAcceptable

| Reason | What it means, and what to do |
|---|---|
| `Issuing` | A certificate could not be written yet. The message says why; Lodia tries again. |
| `CAExpired` | A CA has ended. [Rotate](../guides/rotate-credentials.md#when-the-nodes-have-to-join-again) the client CA and join the nodes again; for another see [its section](../runbooks/ca-key.md#without-a-copy). |
| `SecretsControlledElsewhere` | As `ObjectsControlledElsewhere`, for Secrets: nothing is renewed meanwhile. |
| `SecretUnreadable` | The encryption key or the ServiceAccount key [is lost or damaged](../runbooks/ca-key.md). |
| `SecretsExist` | A cluster from a `Backup` takes over no Secret it does not own. Before its first start, delete those the message names. Later, [put them back](../runbooks/ca-key.md#put-a-secret-back): without them its nodes are cut off. |
| `Valid` | No CA ends within a year. |
| `CAExpiring` | A CA ends within a year. [Rotate](../guides/rotate-credentials.md) the client CA; for another see [its section](../runbooks/ca-key.md#without-a-copy). |

## AccessReady

| Reason | What it means, and what to do |
|---|---|
| `Bound` | The rights are there. |
| `Binding` | The cluster has not confirmed them yet; the message says why. |

## DatastoreReady

| Reason | What it means, and what to do |
|---|---|
| `Provisioning` | etcd is being made, or the message names what it lacks, such as [a certificate](../operate/troubleshooting.md#a-certificate-of-etcd-is-gone). If this stays, read the events and logs of its pods and etcd-druid. |
| `QuorumLost` | [Too few members work](../runbooks/etcd-quorum.md), so the API is down. A single member comes back by itself once its bucket answers. |
| `SpaceExceeded` | [etcd is full](../runbooks/etcd-full.md). Within minutes Lodia frees what it can. |
| `MemberRestored` | A member lost its data, and the newest writes are gone, or all if the message says it started empty. [See that the rest restarted](../runbooks/etcd-quorum.md#4-after-a-restore-see-that-the-rest-restarted), or [replace the cluster](../guides/replace.md). |
| `VolumesExist` | Disks of another UID are in the way. If the management cluster was restored, they hold this cluster's data: keep them, and restore [its etcd](../operate/ca-keys.md#the-management-cluster-itself). If they are an earlier cluster's and unneeded, [delete them](../guides/delete.md#what-happens-to-the-data). |
| `DatastoreClassAmbiguous` | Several classes are marked as the default. Leave the mark on one. |
| `Restoring` | The `Backup` is being copied in. |
| `BackupNotFound` | This namespace has no such `Backup`. Create the cluster again with the right name. |
| `BackupIncompatible` | The version, the networking or the quota differ from the `Backup`'s. Create the cluster again as the message says. |
| `CAPredatesControlPlane` | The cluster's Secrets came back without its data. If the management cluster was lost, restore its etcd. Otherwise create this cluster again from a [`Backup`](../guides/replace.md), or put in [a new CA](../runbooks/ca-key.md#cakey-cluster) to start empty. |

## APIServerReady

| Reason | What it means, and what to do |
|---|---|
| `Unavailable` | A component has no working pod. [See why](../operate/troubleshooting.md#a-pod-does-not-start). |
| `ProgressDeadlineExceeded` | New pods are not ready after ten minutes; old ones may still work. [See why](../operate/troubleshooting.md#a-pod-does-not-start). |
| `AuthenticationInvalid` | `apiServer.authentication` has an error, quoted in the message. The API server goes on with what it had, or with no provider if that no longer loads. |
| `DiscoveryUnsupported` | The cluster works, but its [public issuer](../guides/workload-identity.md) is not in use. |
| `TooManyIssuers` | The cluster accepts ten issuers already, so the next change waits until the day in the message. |

## RoutesReady and LoadBalancerReady

| Reason | What it means, and what to do |
|---|---|
| `Accepted` | The Gateway has taken every route. |
| `GatewayNotFound` | The Gateway does not exist. Create it under the name the cluster gives. |
| `GatewayUnsupported` | The listener is missing, has another port or does not pass TLS through. If the Gateway API came after Lodia, restart Lodia. |
| `RouteNotAccepted` | The Gateway has not taken a route. Often its listener does not allow this namespace. |
| `HostnameConflict` | Another cluster or route, which the message names, was first. |
| `WaitingForLoadBalancer` | A load balancer has [no address yet](../install/addresses.md#when-the-address-does-not-come). |
| `AddressMismatch` | It has [another address](../install/addresses.md#when-the-address-does-not-come) than the one you named. |
| `Unverified` | It reports a name and no address: check the address yourself. |

## AddonsApplied and AddonsAvailable

| Reason | What it means, and what to do |
|---|---|
| `Applied`, `Available` | They are written; they run. |
| `Applying` | The cluster's API stopped answering halfway, or the message names a ConfigMap to delete. |
| `RolloutPending` | Pods are not ready: normal without a node and a network plugin. |

## Reachable

| Reason | What it means, and what to do |
|---|---|
| `Reachable` | The endpoint answers. |
| `ExternalProbeFailed` | The API server works, but [the way to it does not](../operate/troubleshooting.md#the-api-does-not-answer). |
| `InternalProbeFailed` | The API server itself does not answer. See `APIServerReady`. |

## ControllersLeading and ControllerManagerHeld

| Reason | What it means, and what to do |
|---|---|
| `Leading` | Both are at work. |
| `ControllerManagerNotLeading`, `SchedulerNotLeading` | Without a controller manager Deployments get no pods; without a scheduler new pods stay `Pending`. Read its pod's events and log. |
| `AwaitingRelease` | The cluster starts from a `Backup` and waits [until you release it](../guides/replace.md#before-you-release-it). The message counts what its controllers will act on. |
| `SourceExists` | You released it, but its source still exists. [Make it safe](../guides/replace.md#before-you-release-it) first, then delete the old one. If you only wanted to look, delete the new one. |
| `Held`, `NodesSilent` | [Most nodes are silent](../runbooks/nodes-cut-off.md), and Lodia keeps their pods. |
| `NotHeld` | The usual state. |
| `HoldBlocked` | Most nodes are silent, but Lodia could not take the controller manager's Lease: the message says why. |
| `Disabled` | `health.holdControllerManager` is false. |
| `TooManyNodes` | The nodes are past [`health.maxNodes`](configuration.md#clusters) or another bound the message names: Lodia counts none. |

## BackupReady

| Reason | What it means, and what to do |
|---|---|
| `BackupSucceeded` | Snapshots arrive, and with [trial restores](../concepts/rehearsed-restores.md) on, the last worked. |
| `SnapshotsPending`, `Rehearsing` | Nothing is saved, or tried, yet. |
| `BackupFailed`, `RehearsalFailed` | Snapshots stopped arriving, or do not restore: [what to do](../operate/alerts.md#lodiabackupnotready). |
| `StoreUnsupported` | Someone changed the `Etcd`'s bucket by hand: undo that. |

## Progressing

| Reason | What it means, and what to do |
|---|---|
| `Idle` | Nothing changes or waits. |
| `RollingOut` | Pods are being replaced or are missing: the message says whose, and what waits. If this stays, read their events. |
| `Upgrading` | The Kubernetes version is changing: the message says how far, and what waits. |
| `Maintaining` | A change Lodia started is under way or being watched. |
| `WaitingForWindow` | A change waits for [the window](../guides/upgrade-kubernetes.md#maintenance-windows). |
| `WaitingForReady` | A change waits until Lodia knows whether the cluster is `Ready`. |
| `FleetLimit` | A change waits its turn behind [other clusters](../install/upgrade.md#how-it-reaches-your-clusters). |
| `WaitingForNodes` | An upgrade waits for kubelets more than three minor versions behind, or that Lodia cannot count. |
| `ControllerManagerHeld` | An upgrade waits for the [silent nodes](../runbooks/nodes-cut-off.md). |
| `MaintenanceFailed` | A change that Lodia started [has failed](../runbooks/stuck-upgrade.md#3-if-it-was-an-update-by-lodia). |
| `TimeZoneUnsupported` | The window's time zone is unknown. Write it like `Europe/Kyiv`. |
| `Unsupported` | This release lacks [the version](versions.md) in the message. Set another, or run a release with it. |

While the cluster is not `Ready`, a change waits under that reason.
So does a release, under `BackupFailed` of a single etcd.

## Rehearsed

| Reason | What it means, and what to do |
|---|---|
| `Rehearsing` | The copy runs, or the message says what its pod waits for. |
| `RehearsalLimit` | Enough other copies are running. |
| `Passed` | It went well, and the upgrade goes on. |
| `APIServerFailed`, `ListFailed`, `CopyFailed` | [The copy failed](../concepts/rehearsed-upgrades.md#when-the-copy-fails). |

## Backup

| Reason | What it means, and what to do |
|---|---|
| `WaitingForAPIServer` | The API servers do not all run one version yet, as in an upgrade. |
| `Snapshotting` | It waits for a fresh snapshot. If this stays, the bucket does not answer. |
| `Copying` | The snapshot is being copied. |
| `Rehearsing` | A pod restores the copy to check it. |
| `Completed` | If the message says `not rehearsed`, [start a cluster from it](../guides/replace.md) to see it restore. |
| `SealLost` | The object came back without its status or under a new UID, so it restores nothing. Use another `Backup`. If the management cluster was lost, restore [its etcd](../operate/ca-keys.md#the-management-cluster-itself). |
| `StoreMoved` | The class names another bucket now. Note the copy's place in the message, annotate the `Backup` with `lodia.io/keep-snapshots=true`, and delete the copy yourself. Naming the old bucket again would move every cluster on the class. |
| `Kept` | `lodia.io/keep-snapshots` keeps the copy, where the message says. |
| `Deleted` | The copy is gone. |

## KubeconfigRequest, CredentialRotation and ComponentCredential

| Reason | What it means, and what to do |
|---|---|
| `RequestInvalid` | `spec.request` is damaged, or Lodia does not take its kind of key. Create another. |
| `Preparing` | The new CA is added beside the old. |
| `Prepared` | Both work until `status.distrustTime`. By then, ask for new kubeconfigs (`KubeconfigRequestCA`), or with `Revoke` and a grace join the nodes again. |
| `Completing` | The old one is leaving. |
| `RotationInProgress` | Another is running, so this one does nothing. Create it again afterwards if still needed. |
| `RecordLost` | Lodia has acted on it before, or on its original. Create another only if the credential still has to go. |
| `AwaitingRelease` | No token comes until [you release](../guides/replace.md#before-you-release-it) the restored cluster and its source is gone. |
