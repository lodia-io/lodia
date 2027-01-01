# A minor step is rehearsed on a copy of the API server before its `Backup`

Decided 2026-11-20.

## Decision

Before a minor step Lodia starts one pod beside the tenant: an API server of the next version over a fresh snapshot of the tenant's etcd.
The step goes on only if that copy starts and can list the tenant's objects.
Then comes the `Backup`, then the [roll](upgrade-order.md).

The copy is the render of the tenant's own API server at the next version, and only this differs:

- its etcd is in the pod, restored from the snapshot, and never compacts;
- its API server [does not wait for etcd](an-api-server-waits-for-etcd.md), which has started before it;
- it calls no admission webhook, and has no konnectivity-server, no gate that waits for one and no end of the tunnel with its `tcp_wmem`;
- it loads the audit policy and records nothing;
- of the API server's probes only a readiness probe is left, it has no `preStop` sleep, and its termination message quotes its log;
- it is one Pod that no Service selects and no rule spreads, with five seconds to stop and no limit on its ephemeral storage;
- the API server starts again only after a failure, and the pod is gone after 15 minutes at the latest, unless the `ControlPlane` is paused.

An edit of `spec` is rehearsed again at once, even after the `Backup`, which then still counts.
One that [gives the step up](upgrade-order.md) ends the rehearsal, and what `Rehearsed` said of it goes.
A rehearsal that failed runs again by itself every 10 to 20 minutes, or sooner if the copy could not be created.
At most `fleet.maxConcurrentRehearsals` copies run at a time, five by default, apart from the slots of a [release](release-by-grant.md).
`0` turns rehearsals off for every tenant.

## Why

- A flag or a gate that the next minor has removed stops the new API server at its start.
  Without a rehearsal the target has moved by then, and Lodia takes no minor back.
- The copy finds what no table of removed gates can: an object that the next version cannot decode fails its list.
- The tenant does not feel it.
  In an experiment of 14 copies it answered every one of 12,044 requests.
- A webhook is out of the copy's reach.
  With the webhook plugins on, each of its first writes would wait for the [whole timeout](https://github.com/kubernetes/api/blob/v0.37.2/admissionregistration/v1/types.go#L907-L908), and one webhook that fails closed would stop it.

## Rejected

- **A rehearsal after the `Backup`:** after one that fails for days the `Backup` is stale.
- **An `Etcd` of etcd-druid's for the copy:** volumes, certificates and a policy for a pod that lives a minute.
- **The snapshot of the pre-upgrade `Backup`:** a class without a store would have no rehearsal.
- **A snapshot that the operator takes:** the tenant's data would pass through the operator.
- **Counting the objects on both sides:** the copy's own first writes make the counts differ, and an object that cannot be read fails its list anyway.
- **A field that skips it for one tenant:** the API would carry it for good, and the operator's switch is enough.

## Consequences

- What [the copy cannot find](../concepts/rehearsed-upgrades.md#what-the-copy-cannot-find) still stops the real step, such as a webhook that refuses the next version's first writes.
- What the copy cannot read is only named in the verdict: an API that the next version no longer serves, an aggregated one, and a CRD that a webhook converts.
- For its minute the copy holds the tenant's Secrets, and a copy of its data on the node's disk.

## Code

- `internal/controller/workloads/rehearsalcopy.go` — the copy, locked down by `internal/podsecurity`, as the [rehearsal of a restore](rehearse-a-restore.md) is.
  `TestTheCopyChangesOnlyWhatTheDecisionLists` holds the list above.
- `internal/controller/workloads/rehearsal.go` — when a copy runs and what its pod says; `rehearsalsweep.go`, what it can read.
- `rehearse` in `internal/controller/lifecycle/decide.go` — the step.
