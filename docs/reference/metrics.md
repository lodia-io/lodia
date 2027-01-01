---
description: "The Prometheus metrics of the Lodia operator, with their labels and what each measures."
---

# Metrics

The operator serves these on port 8443, the leader alone.
[Monitor](../operate/monitor.md) says how to scrape them.

A metric is absent while what it reports is.

## Of a cluster

Each carries the labels `namespace` and `controlplane`.

| Metric | Meaning |
|---|---|
| `lodia_controlplane_info` | always 1; labels `uid`, `kubernetes_version` and `endpoint_mode` |
| `lodia_controlplane_condition` | 1 for the status a condition has, 0 for the other two; labels `type` and `status` |
| `lodia_controlplane_condition_reason` | 1 for the reason a condition has; labels `type` and `reason` |
| `lodia_controlplane_condition_last_transition_timestamp_seconds` | when a condition's status last changed; label `type` |
| `lodia_controlplane_metadata_generation` | the generation of the object |
| `lodia_controlplane_status_observed_generation` | the generation that `status` describes |
| `lodia_controlplane_component_replicas` | how many pods a component should have; label `component` |
| `lodia_controlplane_component_replicas_ready` | how many of them are ready; label `component` |
| `lodia_controlplane_certificates_expiration_timestamp_seconds` | when the first of its certificates expires |
| `lodia_controlplane_rotation` | 1 for each [`CredentialRotation`](../guides/rotate-credentials.md) that is not `Completed`; labels `credentialrotation`, `credential` and `reason` |
| `lodia_controlplane_rotation_node_cutoff_timestamp_seconds` | when one of them cuts off each node that has not followed it; labels `credentialrotation` and `credential` |
| `lodia_controlplane_kubernetes_end_of_support_timestamp_seconds` | when its Kubernetes version leaves support |

### Nodes

| Metric | Meaning |
|---|---|
| `lodia_controlplane_nodes` | how many nodes it has |
| `lodia_controlplane_nodes_ready` | how many are ready |
| `lodia_controlplane_nodes_outdated_kubelets` | how many run an older kubelet than the control plane |
| `lodia_controlplane_nodes_counted` | how many Lodia watches to [tell a broken link](../concepts/silent-nodes.md) |
| `lodia_controlplane_nodes_silent` | how many of those are silent |

### etcd

Lodia asks every etcd once a minute.

| Metric | Meaning |
|---|---|
| `lodia_controlplane_datastore_has_leader` | 1 while a quorum of members names one leader, else 0 |
| `lodia_controlplane_datastore_db_size_bytes` | the size of the largest member's file, which etcd holds against its quota |
| `lodia_controlplane_datastore_db_size_in_use_bytes` | how much of it is in use; etcd fills the rest again |
| `lodia_controlplane_datastore_quota_bytes` | the quota |
| `lodia_controlplane_datastore_replicas` | how many members it should have |
| `lodia_controlplane_datastore_replicas_ready` | how many are ready |
| `lodia_controlplane_datastore_replicas_updated` | how many run the newest settings |
| `lodia_controlplane_datastore_member_restore_timestamp_seconds` | when a member came back from snapshots or empty; label `from` |

### Upgrades and maintenance

| Metric | Meaning |
|---|---|
| `lodia_controlplane_upgrade_start_timestamp_seconds` | when the upgrade under way started; label `step` |
| `lodia_controlplane_operator_revision_granted` | 1 once the cluster may run with the release of Lodia that is installed |
| `lodia_controlplane_maintenance_schedule_timestamp_seconds` | when a waiting change may start; a time in the past means that it waits for its turn |
| `lodia_controlplane_maintenance_slot_acquire_timestamp_seconds` | when the cluster's turn came |

## Of the operator

| Metric | Meaning |
|---|---|
| `lodia_cache_behind_seconds` | for how long clusters have waited for Lodia to see its own last writes, or what stood at its start; 0 while none waits |
| `lodia_fleet_max_concurrent_rollouts` | how many clusters Lodia changes at once |
| `lodia_health_hold_threshold_ratio` | the share of silent nodes that makes Lodia stop a controller manager |
| `lodia_health_nodes_sample_lag_seconds` | how late a check of the nodes started, a histogram |
| `lodia_health_probe_failures_total` | how many probes of the clusters' APIs failed; label `path` |

It also serves [controller-runtime's metrics](https://book.kubebuilder.io/reference/metrics-reference) of its controllers.
