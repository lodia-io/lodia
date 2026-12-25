---
description: "Runbook: most nodes went silent at once because the link to the control plane broke, or because their machines are gone. Find out which."
---

# Nodes are cut off

Alert: [`LodiaControllerManagerHeld`](../operate/alerts.md#lodiacontrollermanagerheld).

Most nodes of a cluster went silent together: the link to them is broken, or their machines were removed or stopped without a drain.
Lodia cannot tell which.
It has [stopped the controller manager](../concepts/silent-nodes.md), so that nothing moves the pods, which keep running behind a broken link.

## 1. See whether the machines run

Look at the list of instances in the cloud, or ask whoever runs the machines.

- They run: the link is broken, so go on with step 2.
- They are gone or stopped: [delete their Nodes](#if-the-machines-are-gone), and that is all.

## 2. See how bad it is

```sh
kubectl -n team-a get controlplane prod-eu \
  -o jsonpath='{.status.health.controllerManagerHold}'
```

It says since when, and how many nodes are silent.

## 3. Mend the link

Check in this order:

1. the Gateway or the load balancer of the cluster's endpoint;
2. the DNS name of the endpoint, as the nodes resolve it;
3. the network between the nodes and the endpoint;
4. the endpoint itself: if it changed, [give the nodes the new one](../operate/troubleshooting.md#nodes-go-silent-after-the-endpoint-changed).

On a node, `curl -k https://<the endpoint>/readyz` should print `ok`, and `journalctl -u kubelet` shows the requests that fail.

Leave the controller manager alone: that it stands still is what keeps the pods in place.
Do not cordon or drain the silent nodes either: they no longer count then, and the controller manager starts again.

Two minutes after the nodes are back, everything goes on by itself.

## If the machines are gone

`kubectl get nodes` still shows their Nodes as `Ready`, since the stopped controller manager is what would mark them.
Once you are sure that they are off, delete their Nodes:

```sh
kubectl --kubeconfig prod-eu.kubeconfig delete node <node>
```

Within five minutes the controller manager works again, and their pods start on the nodes that are left.

To turn the hold off instead may not be enough: in some clusters Kubernetes itself moves no pod while most nodes are not ready.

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

About six minutes later Kubernetes may start to move the pods of the nodes that have not joined yet.

Afterwards set it back to `true`.
Until then the next broken link can move the pods, too, and no alert warns you.
