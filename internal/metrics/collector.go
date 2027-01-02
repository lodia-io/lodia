// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package metrics builds Lodia's metrics at each scrape, in the leader alone
// (docs/decisions/metrics-are-part-of-the-api.md).
package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/versions"
)

// listTimeout is below Prometheus' default scrape timeout of 10 s: a list waits for an informer that has not synced as long as its context lets it.
const listTimeout = 5 * time.Second

var (
	info = perControlPlane("lodia_controlplane_info",
		"1 for every ControlPlane: its UID, status.kubernetes.version, empty while absent, and the member of spec.endpoint that is set.",
		"uid", "kubernetes_version", "endpoint_mode")
	condition = perControlPlane("lodia_controlplane_condition",
		"1 for the status of each condition in status.conditions and 0 for its other two; a type absent from status has no series.",
		"type", "status")
	conditionReason = perControlPlane("lodia_controlplane_condition_reason",
		"1 for the reason of each condition in status.conditions.",
		"type", "reason")
	conditionLastTransition = perControlPlane("lodia_controlplane_condition_last_transition_timestamp_seconds",
		"The lastTransitionTime of each condition in status.conditions.",
		"type")
	generation = perControlPlane("lodia_controlplane_metadata_generation",
		"metadata.generation.")
	observedGeneration = perControlPlane("lodia_controlplane_status_observed_generation",
		"status.observedGeneration: the newest generation every readiness condition has been reported for.")
	nodes = perControlPlane("lodia_controlplane_nodes",
		"status.nodes.total: the tenant's nodes.")
	nodesReady = perControlPlane("lodia_controlplane_nodes_ready",
		"status.nodes.ready: the tenant's nodes that are Ready.")
	nodesOutdatedKubelets = perControlPlane("lodia_controlplane_nodes_outdated_kubelets",
		"status.nodes.outdatedKubelets: the tenant's nodes whose kubelet runs an older minor than status.kubernetes.version; absent while status.nodes.truncated is true.")
	componentReplicas = perControlPlane("lodia_controlplane_component_replicas",
		"status.components.<component>.desiredReplicas: the replicas the component's Deployment asks for.",
		"component")
	componentReplicasReady = perControlPlane("lodia_controlplane_component_replicas_ready",
		"status.components.<component>.readyReplicas: those of them that are ready.",
		"component")
	datastoreReplicas = perControlPlane("lodia_controlplane_datastore_replicas",
		"status.datastore.desiredReplicas: the members the etcd asks for.")
	datastoreReplicasReady = perControlPlane("lodia_controlplane_datastore_replicas_ready",
		"status.datastore.readyReplicas: those of them that are ready.")
	datastoreReplicasUpdated = perControlPlane("lodia_controlplane_datastore_replicas_updated",
		"status.datastore.updatedReplicas: those of them that run the current template of the StatefulSet <controlplane>-etcd and are available; absent while it is.")
	datastoreQuota = perControlPlane("lodia_controlplane_datastore_quota_bytes",
		"The quota in the template of the StatefulSet <controlplane>-etcd: the database size at which etcd arms NOSPACE.")
	datastoreDBSize = perControlPlane("lodia_controlplane_datastore_db_size_bytes",
		"The largest dbSize among the etcd's members that answered the last sample; absent when none did and wherever lodia_controlplane_datastore_has_leader is.")
	datastoreDBSizeInUse = perControlPlane("lodia_controlplane_datastore_db_size_in_use_bytes",
		"The largest dbSizeInUse among the etcd's members that answered the last sample: the database size without the pages that etcd will use again; absent wherever lodia_controlplane_datastore_db_size_bytes is.")
	datastoreHasLeader = perControlPlane("lodia_controlplane_datastore_has_leader",
		"The last sample of the etcd: 1 when a quorum of the voting members answered naming one leader, else 0; absent while the ControlPlane is paused or being deleted, until its etcd is formed, and after a pass that could not read the cache, or the client certificate in time, until one does.")
	datastoreMemberRestore = perControlPlane("lodia_controlplane_datastore_member_restore_timestamp_seconds",
		"status.memberRestore.detectionTime, labelled with its from: when Lodia found a member of the etcd restored from the store's snapshots (Snapshots) or started empty (Empty), up to about two minutes after it happened; absent without a record.",
		"from")
	operatorRevisionGranted = perControlPlane("lodia_controlplane_operator_revision_granted",
		"1 when status.target.operatorRevision is the running operator's revision, else 0.")
	slotAcquireTime = perControlPlane("lodia_controlplane_maintenance_slot_acquire_timestamp_seconds",
		"status.maintenance.slotAcquireTime: when the change Lodia started took a slot of the fleet, which the tenant holds while this series exists.")
	scheduleTime = perControlPlane("lodia_controlplane_maintenance_schedule_timestamp_seconds",
		"status.target.scheduleTime: when a change Lodia initiates may roll; at or before now the tenant is queued for a slot, later it waits for its window.")
	upgradeStart = perControlPlane("lodia_controlplane_upgrade_start_timestamp_seconds",
		"status.kubernetes.upgrade.startTime, labelled with its step: when the version change in progress started.",
		"step")
	certificatesExpiration = perControlPlane("lodia_controlplane_certificates_expiration_timestamp_seconds",
		"status.certificatesNotAfter: the earliest expiry among the certificates that Lodia keeps in Secrets for the ControlPlane, its CAs among them. It counts each Secret's own certificate, an older one of etcd's until every member runs the newest, and leaves out the replaced certificates in the CA bundles, the link behind a certificate, and a kubelet signer that does not sign yet.")
	rotation = perControlPlane("lodia_controlplane_rotation",
		"1 for the reason of Ready of each CredentialRotation of the ControlPlane that is not Completed.",
		"credentialrotation", "credential", "reason")
	rotationCutoff = perControlPlane("lodia_controlplane_rotation_node_cutoff_timestamp_seconds",
		"status.graceEndTime of each CredentialRotation of the ControlPlane that is Prepared, or Paused since, and then cuts off every node that has not followed it: one of ClusterCA, whose key is lost, and one of KubeletSigner whose gracePeriodSeconds is below the 30 days within which each node renews its certificate by itself.",
		"credentialrotation", "credential")
	endOfSupport = perControlPlane("lodia_controlplane_kubernetes_end_of_support_timestamp_seconds",
		"The end-of-support date, at 00:00 UTC, that the version table gives the minor of status.kubernetes.version; absent while the version is absent and for a minor outside the table.")
	nodesSilent = perControlPlane("lodia_controlplane_nodes_silent",
		"The nodes that count whose Lease Lodia has not seen change for health.silentAfter, in its last list of the node Leases. Absent while that list is missing, or a list of the Leases or of the Nodes stopped at a bound, or the tenant's hold is off, before Lodia's first list of the Nodes, and until Lodia's clock of the Leases has run health.silentAfter.")
	nodesCounted = perControlPlane("lodia_controlplane_nodes_counted",
		"The nodes that count towards the hold of the controller manager in Lodia's last list of the node Leases: those with a Lease that are Ready, or turned Unknown less than 5 minutes before the hold began, but for the silent ones that are cordoned or being deleted. Absent while lodia_controlplane_nodes_silent is.")
	cacheBehind = prometheus.NewDesc("lodia_cache_behind_seconds",
		"How long the longest wait of a pass for the manager's cache has lasted, 0 while none waits. A pass waits until the cache holds everything that its controller has written and read live, and after a start also what the first live list of each kind found.", nil, nil)
	maxConcurrentRollouts = prometheus.NewDesc("lodia_fleet_max_concurrent_rollouts",
		"fleet.maxConcurrentRollouts: how many tenants may hold a slot of the fleet at once.", nil, nil)
	holdThresholdRatio = prometheus.NewDesc("lodia_health_hold_threshold_ratio",
		"health.nodeLeaseFailureFraction: the share of the counted nodes that are silent at which Lodia holds a tenant's controller manager.", nil, nil)

	descs = []*prometheus.Desc{
		info, condition, conditionReason, conditionLastTransition, generation, observedGeneration,
		nodes, nodesReady, nodesOutdatedKubelets, componentReplicas, componentReplicasReady,
		datastoreReplicas, datastoreReplicasReady, datastoreReplicasUpdated,
		datastoreQuota, datastoreDBSize, datastoreDBSizeInUse, datastoreHasLeader, datastoreMemberRestore, operatorRevisionGranted,
		slotAcquireTime, scheduleTime, upgradeStart, cacheBehind, maxConcurrentRollouts, holdThresholdRatio,
		certificatesExpiration, rotation, rotationCutoff, endOfSupport, nodesSilent, nodesCounted,
	}

	statuses = []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionUnknown}
)

func perControlPlane(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc(name, help, append([]string{"namespace", "controlplane"}, labels...), nil)
}

func NewSampleLag() prometheus.Histogram {
	return prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "lodia_health_nodes_sample_lag_seconds",
		Help:    "How much later than its due time, the end of the last one plus the requeue it returned, a pass of the controller health-nodes that read its ControlPlane started: the delay in that controller's queue and behind the cache, for which the margin of the controller manager's hold keeps 10 seconds.",
		Buckets: []float64{0.25, 0.5, 1, 2.5, 5, 10, 30},
	})
}

func NewProbeFailures() *prometheus.CounterVec {
	failures := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "lodia_health_probe_failures_total",
		Help: "Lodia's health probes that failed, by path, whether or not health.failureThreshold failed passes in a row turned Reachable False.",
	}, []string{"path"})
	// Each path has a series before its first failure.
	for _, path := range []string{lodiav1alpha1.MetricProbeAPI, lodiav1alpha1.MetricProbeInternal, lodiav1alpha1.MetricProbeTunnel, lodiav1alpha1.MetricProbeKonnectivity} {
		failures.WithLabelValues(path)
	}
	return failures
}

type EtcdSample struct {
	// HasLeader says whether a quorum of the voting members names one leader.
	HasLeader bool
	// DBSize is the largest among the members, the size that etcd holds against its quota.
	DBSize *int64
	// DBSizeInUse is the largest among them, too: what a defragmentation would leave.
	DBSizeInUse int64
}

// Collector keeps no state, since scrapes may run at once.
type Collector struct {
	// Reader is the manager's cache.
	Reader                   client.Reader
	Elected                  <-chan struct{}
	Revision                 string
	MaxConcurrentRollouts    int
	NodeLeaseFailureFraction int
	EtcdSample               func(types.NamespacedName, types.UID) (EtcdSample, bool)
	NodeCounts               func(types.NamespacedName, types.UID) (silent, counted int, ok bool)
	CacheBehind              func() time.Duration
	// No registry holds these two, or the standby would serve them, too.
	SampleLag     prometheus.Histogram
	ProbeFailures *prometheus.CounterVec
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range descs {
		ch <- desc
	}
	c.SampleLag.Describe(ch)
	c.ProbeFailures.Describe(ch)
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	// The standby serves none, or every series would be there twice.
	select {
	case <-c.Elected:
	default:
		return
	}
	// Before the lists, which may fail: it says how far to trust the cache that they read.
	ch <- prometheus.MustNewConstMetric(cacheBehind, prometheus.GaugeValue, c.CacheBehind().Seconds())
	ctx, cancel := context.WithTimeout(context.Background(), listTimeout)
	defer cancel()
	var list lodiav1alpha1.ControlPlaneList
	if err := c.Reader.List(ctx, &list); err != nil {
		logf.Log.WithName("metrics").Error(err, "could not list the ControlPlanes: of Lodia's own metrics this scrape has only lodia_cache_behind_seconds")
		return
	}
	var sets appsv1.StatefulSetList
	if err := c.Reader.List(ctx, &sets); err != nil {
		logf.Log.WithName("metrics").Error(err, "could not list the StatefulSets: of Lodia's own metrics this scrape has only lodia_cache_behind_seconds")
		return
	}
	var rotations lodiav1alpha1.CredentialRotationList
	if err := c.Reader.List(ctx, &rotations); err != nil {
		logf.Log.WithName("metrics").Error(err, "could not list the CredentialRotations: of Lodia's own metrics this scrape has only lodia_cache_behind_seconds")
		return
	}
	ch <- prometheus.MustNewConstMetric(maxConcurrentRollouts, prometheus.GaugeValue, float64(c.MaxConcurrentRollouts))
	ch <- prometheus.MustNewConstMetric(holdThresholdRatio, prometheus.GaugeValue, float64(c.NodeLeaseFailureFraction)/1000)
	c.SampleLag.Collect(ch)
	c.ProbeFailures.Collect(ch)
	byName := make(map[types.NamespacedName]*appsv1.StatefulSet, len(sets.Items))
	for i := range sets.Items {
		byName[client.ObjectKeyFromObject(&sets.Items[i])] = &sets.Items[i]
	}
	for i := range list.Items {
		cp := &list.Items[i]
		c.collect(ch, cp, byName[types.NamespacedName{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}])
	}
	for i := range rotations.Items {
		collectRotation(ch, &rotations.Items[i])
	}
}

func collectRotation(ch chan<- prometheus.Metric, o *lodiav1alpha1.CredentialRotation) {
	ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	if ready == nil || ready.Status == metav1.ConditionTrue {
		return
	}
	labels := []string{o.Namespace, o.Spec.ControlPlaneRef.Name, o.Name, string(o.Spec.Credential)}
	if end := o.Status.GraceEndTime; end != nil && (ready.Reason == lodiav1alpha1.ReasonPrepared || ready.Reason == lodiav1alpha1.ReasonPaused) && cutsNodesOff(o.Spec) {
		ch <- prometheus.MustNewConstMetric(rotationCutoff, prometheus.GaugeValue, seconds(*end), labels...)
	}
	ch <- prometheus.MustNewConstMetric(rotation, prometheus.GaugeValue, 1, append(labels, ready.Reason)...)
}

// cutsNodesOff is for a rotation whose grace has an end, which one of the cluster CA has only where the key of the old one is lost.
func cutsNodesOff(spec lodiav1alpha1.CredentialRotationSpec) bool {
	return spec.Credential == lodiav1alpha1.RotationCredentialClusterCA ||
		spec.Credential == lodiav1alpha1.RotationCredentialKubeletSigner && spec.GracePeriodSeconds != nil && *spec.GracePeriodSeconds < int64(certs.KubeletClientLifetime/time.Second)
}

func (c *Collector) collect(ch chan<- prometheus.Metric, cp *lodiav1alpha1.ControlPlane, set *appsv1.StatefulSet) {
	emit := func(desc *prometheus.Desc, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, append([]string{cp.Namespace, cp.Name}, labels...)...)
	}
	status := &cp.Status

	var version string
	if status.Kubernetes != nil {
		version = status.Kubernetes.Version
	}
	endpoint := lodiav1alpha1.MetricEndpointNodePort
	switch {
	case cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}):
		endpoint = lodiav1alpha1.MetricEndpointGateway
	case cp.Spec.Endpoint.LoadBalancer != nil:
		endpoint = lodiav1alpha1.MetricEndpointLoadBalancer
	}
	emit(info, 1, string(cp.UID), version, endpoint)
	minor, _ := versions.Minor(version)
	if day, ok := versions.EndOfSupport(minor); ok {
		emit(endOfSupport, float64(day.Unix()))
	}

	for _, cond := range status.Conditions {
		for _, s := range statuses {
			emit(condition, oneIf(cond.Status == s), cond.Type, string(s))
		}
		emit(conditionReason, 1, cond.Type, cond.Reason)
		emit(conditionLastTransition, seconds(cond.LastTransitionTime), cond.Type)
	}

	emit(generation, float64(cp.Generation))
	if g := status.ObservedGeneration; g != nil {
		emit(observedGeneration, float64(*g))
	}

	if n := status.Nodes; n != (lodiav1alpha1.NodesStatus{}) {
		emit(nodes, float64(ptr.Deref(n.Total, 0)))
		emit(nodesReady, float64(ptr.Deref(n.Ready, 0)))
		if !ptr.Deref(n.Truncated, false) {
			emit(nodesOutdatedKubelets, float64(ptr.Deref(n.OutdatedKubelets, 0)))
		}
	}
	if silent, counted, ok := c.NodeCounts(client.ObjectKeyFromObject(cp), cp.UID); ok {
		emit(nodesSilent, float64(silent))
		emit(nodesCounted, float64(counted))
	}

	if components := status.Components; components != nil {
		for _, component := range []struct {
			name   string
			status lodiav1alpha1.ComponentStatus
		}{
			{lodiav1alpha1.MetricComponentAPIServer, components.APIServer},
			{lodiav1alpha1.MetricComponentControllerManager, components.ControllerManager},
			{lodiav1alpha1.MetricComponentScheduler, components.Scheduler},
		} {
			if component.status != (lodiav1alpha1.ComponentStatus{}) {
				emit(componentReplicas, float64(ptr.Deref(component.status.DesiredReplicas, 0)), component.name)
				emit(componentReplicasReady, float64(ptr.Deref(component.status.ReadyReplicas, 0)), component.name)
			}
		}
	}

	if d := status.Datastore; d.DesiredReplicas != nil {
		emit(datastoreReplicas, float64(*d.DesiredReplicas))
		emit(datastoreReplicasReady, float64(ptr.Deref(d.ReadyReplicas, 0)))
		if d.UpdatedReplicas != nil {
			emit(datastoreReplicasUpdated, float64(*d.UpdatedReplicas))
		}
	}
	if set != nil && metav1.IsControlledBy(set, cp) {
		emit(datastoreQuota, float64(etcd.Quota(set).Value()))
	}
	if sample, ok := c.EtcdSample(client.ObjectKeyFromObject(cp), cp.UID); ok {
		if sample.DBSize != nil {
			emit(datastoreDBSize, float64(*sample.DBSize))
			emit(datastoreDBSizeInUse, float64(sample.DBSizeInUse))
		}
		emit(datastoreHasLeader, oneIf(sample.HasLeader))
	}

	if r := status.MemberRestore; r != (lodiav1alpha1.MemberRestoreStatus{}) {
		emit(datastoreMemberRestore, seconds(r.DetectionTime), string(r.From))
	}

	emit(operatorRevisionGranted, oneIf(status.Target != nil && status.Target.OperatorRevision == c.Revision))
	if m := status.Maintenance; m != nil && m.SlotAcquireTime != nil {
		emit(slotAcquireTime, seconds(*m.SlotAcquireTime))
	}
	if t := status.Target; t != nil && t.ScheduleTime != nil {
		emit(scheduleTime, seconds(*t.ScheduleTime))
	}
	if k := status.Kubernetes; k != nil && k.Upgrade != (lodiav1alpha1.UpgradeStatus{}) {
		emit(upgradeStart, seconds(k.Upgrade.StartTime), string(k.Upgrade.Step))
	}
	if t := status.CertificatesNotAfter; t != nil {
		emit(certificatesExpiration, seconds(*t))
	}
}

func oneIf(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func seconds(t metav1.Time) float64 { return float64(t.Unix()) }
