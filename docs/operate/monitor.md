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
For more, scrape the members yourself, and open their ports to Prometheus first:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: prod-eu-etcd-metrics
  namespace: team-a
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/managed-by: etcd-druid
      app.kubernetes.io/part-of: prod-eu-etcd
      app.kubernetes.io/name: prod-eu-etcd
  policyTypes: [Ingress]
  ingress:
  - from:
    - namespaceSelector:
        matchLabels: {kubernetes.io/metadata.name: monitoring}
      podSelector:
        matchLabels: {app.kubernetes.io/name: prometheus}
    ports:
    - port: 2379
    - port: 8080
```

Think twice about it.
Port 2379 asks for a client certificate, such as the one in the Secret `prod-eu-apiserver-etcd-client`.
Whoever has it can read and change everything in the cluster.
Port 8080 also lets its callers start snapshots.
