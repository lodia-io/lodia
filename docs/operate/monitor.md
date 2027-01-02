---
description: "Monitor hosted control planes with Prometheus: metrics, alert rules and Grafana dashboards from Lodia's chart."
---

# Monitor

Lodia brings metrics, alerts and dashboards for [prometheus-operator](https://prometheus-operator.dev/).
All are off by default.
Turn them on in the chart's values:

```yaml
metrics:
  service:
    enabled: true
  serviceMonitor:
    enabled: true
    labels: {release: kube-prometheus-stack}
  rules:
    enabled: true
    labels: {release: kube-prometheus-stack}
  dashboards:
    enabled: true
```

Your Prometheus picks monitors and rules by their labels.
With kube-prometheus-stack that is the name of its Helm release, as here.

| Dashboard | What it shows |
|---|---|
| `Lodia / Fleet` | all clusters: which are ready, what is being updated, whose backups or etcd are at risk |
| `Lodia / Control plane` | one cluster: its conditions, pods, etcd, nodes and certificates |
| `Lodia / Operator` | Lodia itself: errors, queues and memory |

[Alerts](alerts.md) says what each alert means, and [Metrics](../reference/metrics.md) lists the metrics.

## If nothing arrives

- **A default-deny policy** in Lodia's namespace: let Prometheus in to port 8443.
- **An answer 403**: the ServiceAccount of your Prometheus needs `get` on the URL `/metrics`.
- **`arbitraryFSAccessThroughSMs.deny`, or a default scrape class with its own authorization**, in your Prometheus: name a scrape class in `metrics.serviceMonitor.scrapeClass`.
- **`enforcedNamespaceLabel`**, in your Prometheus: it puts Lodia's namespace on every cluster's metrics.
  List the ServiceMonitor and the PrometheusRule in `excludedFromEnforcement`.
- **`overrideHonorLabels`** does the same and knows no exception: turn it off.

The alerts count on Prometheus 3 and on its usual 30 seconds between scrapes.
If you write the scrape configuration yourself, call the job `lodia` and set `honor_labels`.

Lodia runs twice, and only the copy that leads reports the clusters.
The other one is not broken.

A Lodia that crashes and comes back every few minutes raises no alert of its own, and most alerts about the clusters stay silent, too.
So alert on pods in a crash loop in Lodia's namespace, as kube-prometheus-stack's `KubePodCrashLooping` does.

## Send the alerts on

An alert about a cluster carries the cluster's namespace, not Lodia's.
So an `AlertmanagerConfig` in `lodia-system` does not see it, unless your Alertmanager uses the matcher strategy `None`.
Route Lodia's alerts in Alertmanager's own configuration.

## etcd's own metrics

Lodia reports the size of every etcd, how much of it is in use, and whether it has a leader.
For more, scrape the pods of etcd yourself, and open their port 2381 to Prometheus first:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: prod-eu-etcd-metrics
  namespace: team-a
spec:
  podSelector:
    matchLabels:
      lodia.io/control-plane: prod-eu
      app.kubernetes.io/name: etcd
  policyTypes: [Ingress]
  ingress:
  - from:
    - namespaceSelector:
        matchLabels: {kubernetes.io/metadata.name: monitoring}
      podSelector:
        matchLabels: {app.kubernetes.io/name: prometheus}
    ports:
    - port: 2381
```

The port is named `metrics`, and the path is `/metrics`, by plain HTTP and without a certificate.
Nobody can read or change the cluster's data through it.
