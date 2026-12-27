---
description: "Collect the logs of hosted control planes, from the API server, the controller manager and the scheduler, with your own collector."
---

# Collect the logs

Lodia sends no logs anywhere: use the collector that your management cluster already has.

Take the pods with the label `lodia.io/control-plane: <cluster>`, and of them these containers:

| Label `app.kubernetes.io/name` | Containers |
|---|---|
| `kube-apiserver` | `kube-apiserver`, and `audit` with an [audit log](audit.md) |
| `kube-controller-manager` | `kube-controller-manager` |
| `kube-scheduler` | `kube-scheduler` |

Lodia keeps these names.
The names of other containers may change.

Leave out the pods with the name `rehearsal`: they only test [an upgrade](../concepts/rehearsed-upgrades.md) or [a restore](../concepts/rehearsed-restores.md).

Tell clusters apart by the pod's namespace and that label, and never by the text of a line.
Anyone who uses a cluster can make its API server log a line of their choice.
Before another cluster takes the name of a deleted one, let the collector send its last lines.

The kubelet keeps 5 files of 10 MiB for each container, so a collector that falls behind loses lines.

## As JSON

```yaml
spec:
  apiServer:
    extraArgs:
    - {name: logging-format, value: json}
```

`controllerManager` and `scheduler` take the same flag.
A few lines stay plain text, such as errors of the HTTP server.

Each start of `kube-apiserver` first logs how Lodia waits for etcd, and each start of `kube-scheduler` how it waits for the API server.
Those few lines are always JSON.

## Before you hand logs to a cluster's owner

- Keep the flag `v`, and every level in `vmodule`, below 8.
  From 8 on the API server logs what it sends to webhooks, Secrets included.
  From 9 on the controller manager logs tokens.
- The logs also show addresses and Service names of your management cluster.
