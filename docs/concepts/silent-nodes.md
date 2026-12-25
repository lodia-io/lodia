---
search_title: "Prevent pod eviction when nodes go NotReady"
description: "Nodes are NotReady after a network partition: how Lodia keeps Kubernetes from evicting healthy pods when the link breaks."
---

# When nodes go silent

Every node tells its API server every ten seconds that it is alive.
When Kubernetes stops hearing from a node, it takes the machine for dead and starts its pods somewhere else.

That is right when one machine dies.
It is wrong when the link between the nodes and the control plane breaks: every machine is fine, and pods that work are thrown out.
With nodes far from their control plane, links do break.

## How Lodia tells them apart

Machines rarely die all at once.
So Lodia counts the silent nodes of each cluster every five seconds:

| | One node is silent | 60% or more are silent |
|---|---|---|
| Lodia concludes | the machine died | the link broke |
| Lodia does | nothing | stops the cluster's controller manager |
| The pods | Kubernetes moves them | stay where they are and keep running |

A cluster with a single node has nothing to compare, so Lodia leaves it alone.
It also leaves alone one with more than [5,000 nodes](../reference/configuration.md#clusters).

The controller manager is the part of Kubernetes that gives up on nodes and removes their pods.
Lodia stops it by holding its leader lease, before it has marked the first node.

When the nodes have been back for two minutes, Lodia lets go.
No node was marked, and no pod was moved, unless Lodia itself restarted just as the link broke.

## Machines that are removed

A machine that somebody removes goes silent too, and that says nothing about the link.
So a node that is cordoned or being deleted never counts as silent.
While it still reports in, it counts like any other: it shows that the link works.
`kubectl drain`, the drain of Cluster API and cluster-autoscaler cordon a node before its machine goes, and Karpenter deletes it first.

In a cluster of two with one node cordoned, only the other can count as silent, so Lodia leaves that cluster alone, too.

Machines that go without a drain still look like a broken link.
That is so for a node group set to zero in the cloud's console, and for spot machines taken back with nothing to drain them.
When they are most of a cluster, its controller manager stands still until somebody [deletes their nodes](../runbooks/nodes-cut-off.md#if-the-machines-are-gone).

## What waits meanwhile

The API keeps answering.
But nothing creates pods for new Deployments, and no new node can join, until the hold ends.

## Change it

- `spec.health.holdControllerManager: false` turns it off for one cluster.
  `spec.paused: true` does so as well.
- The operator's [`health` settings](../reference/configuration.md) change the share of nodes and the delays for all of them.

If an alert brought you here, go to [Nodes are cut off](../runbooks/nodes-cut-off.md).
