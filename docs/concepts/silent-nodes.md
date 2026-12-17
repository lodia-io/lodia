---
description: "Nodes are NotReady after a network partition: how Lodia keeps Kubernetes from evicting healthy pods when the link breaks."
---

# When nodes go silent

Every node tells its API server every ten seconds that it is alive.
When Kubernetes stops hearing from a node, it takes the machine for dead and starts its pods somewhere else.

That is right when one machine dies.
It is wrong when the link between the nodes and the control plane breaks: every machine is fine, and every pod is thrown out.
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

The controller manager is the part of Kubernetes that gives up on nodes and removes their pods.
Lodia stops it by holding its leader lease, before it has marked the first node.

When the nodes have been back for two minutes, Lodia lets go.
No node was marked, and no pod was moved.

## What waits meanwhile

The API keeps answering.
But nothing creates pods for new Deployments, and no new node can join, until the hold ends.

## Change it

- `spec.health.holdControllerManager: false` turns it off for one cluster.
  `spec.paused: true` does so as well.
- The operator's [`health` settings](../reference/configuration.md) change the share of nodes and the delays for all of them.

If an alert brought you here, go to [Nodes are cut off](../runbooks/nodes-cut-off.md).
