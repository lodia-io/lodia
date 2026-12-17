---
description: "Runbook: most nodes are NotReady at once because the link to the control plane broke. Find the break while the pods run on."
---

# Nodes are cut off

Alert: [`LodiaControllerManagerHeld`](../operate/alerts.md#lodiacontrollermanagerheld).

Most nodes of a cluster went silent together, so the link to them is broken, not the machines.
Their pods keep running.
Lodia has [stopped the controller manager](../concepts/silent-nodes.md), so that nothing moves them.

## 1. See how bad it is

```sh
kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.health.controllerManagerHold}'
```

It says since when, and how many nodes are silent.

## 2. Mend the link

Check in this order:

1. the Gateway or the load balancer of the cluster's endpoint;
2. the DNS name of the endpoint, as the nodes resolve it;
3. the network between the nodes and the endpoint.

On a node, `curl -k https://<the endpoint>/readyz` should print `ok`, and `journalctl -u kubelet` shows the requests that fail.

Leave the controller manager alone: that it stands still is what keeps the pods in place.

Two minutes after the nodes are back, everything goes on by itself.

## If the nodes are gone for good

Once you are sure that the machines are off, delete their Nodes:

```sh
kubectl --kubeconfig prod-eu.kubeconfig delete node <node>
```

Within five minutes the controller manager works again, and their pods start on the nodes that are left.

To turn the hold off instead is not enough: while most nodes of a small cluster are not ready, Kubernetes itself moves no pod.

## If the cut lasted more than three days

The certificates of some kubelets may have expired meanwhile, and those nodes stay silent.
If you shortened `cluster-signing-duration`, a tenth of it is enough.
This shows it on a node:

```sh
openssl x509 -noout -enddate -in /var/lib/kubelet/pki/kubelet-client-current.pem
```

Turn the hold off, then [join them again](../guides/join-nodes.md):

```sh
kubectl -n team-a patch controlplane prod-eu --type merge \
  -p '{"spec":{"health":{"holdControllerManager":false}}}'
```

Afterwards set it back to `true`.
Until then the next broken link moves every pod, and no alert warns you.
