---
description: "The Kubernetes versions that Lodia runs, when each loses support, and the version that the management cluster needs."
---

# Versions

## Kubernetes of your clusters

Lodia runs the minor versions that the Kubernetes project maintains, in any of their patches:

| Version | End of support | CoreDNS | konnectivity |
|---|---|---|---|
| 1.38 | 2028-02-28 | 1.15 | 0.37 |
| 1.37 | 2027-10-28 | 1.14 | 0.37 |
| 1.36 | 2027-06-28 | 1.14 | 0.36 |
| 1.35 | 2027-02-28 | 1.13 | 0.35 |

All of them run on etcd 3.5.

The first release of Lodia after that date drops the version: a cluster that still runs it can only upgrade.
The release after that does not run such a cluster at all, so [upgrade](../guides/upgrade-kubernetes.md) in time.

Lodia warns in the message of `Progressing` from 60 days before the date, and with the alert [`LodiaKubernetesEndOfSupport`](../operate/alerts.md#lodiakubernetesendofsupport) from 30 days.
It never upgrades a minor version by itself.

## The management cluster

Kubernetes 1.35 or newer.

## Lodia

Every release so far is a pre-release, and only the newest one gets fixes.
From 1.0 on, the two newest minor versions will.

## The API

`v1alpha1` may change between releases until its freeze is announced in the release notes.
From then on it changes only by addition.
