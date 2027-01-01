// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package metrics_test

import (
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	running  = "v1.0.0+6f1c"
	previous = "v0.9.0+2b7e"
)

var (
	now            = time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)
	beyondAnyClock = time.Date(2100, 1, 1, 3, 0, 0, 0, time.UTC)
)

func ago(d time.Duration) *metav1.Time { return &metav1.Time{Time: now.Add(-d)} }

var conditionTypes = []string{
	lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionAccessReady,
	lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ConditionRoutesReady,
	lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable, lodiav1alpha1.ConditionReachable,
	lodiav1alpha1.ConditionControllersLeading, lodiav1alpha1.ConditionControllerManagerHeld, lodiav1alpha1.ConditionBackupReady,
	lodiav1alpha1.ConditionProgressing, lodiav1alpha1.ConditionReady, lodiav1alpha1.ConditionLoadBalancerReady,
}

type state struct {
	status metav1.ConditionStatus
	reason string
}

var healthy = map[string]state{
	lodiav1alpha1.ConditionCertificatesReady:     {metav1.ConditionTrue, lodiav1alpha1.ReasonIssued},
	lodiav1alpha1.ConditionAccessReady:           {metav1.ConditionTrue, lodiav1alpha1.ReasonBound},
	lodiav1alpha1.ConditionDatastoreReady:        {metav1.ConditionTrue, lodiav1alpha1.ReasonReady},
	lodiav1alpha1.ConditionAPIServerReady:        {metav1.ConditionTrue, lodiav1alpha1.ReasonReady},
	lodiav1alpha1.ConditionRoutesReady:           {metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted},
	lodiav1alpha1.ConditionAddonsApplied:         {metav1.ConditionTrue, lodiav1alpha1.ReasonApplied},
	lodiav1alpha1.ConditionAddonsAvailable:       {metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable},
	lodiav1alpha1.ConditionReachable:             {metav1.ConditionTrue, lodiav1alpha1.ReasonReachable},
	lodiav1alpha1.ConditionControllersLeading:    {metav1.ConditionTrue, lodiav1alpha1.ReasonLeading},
	lodiav1alpha1.ConditionControllerManagerHeld: {metav1.ConditionFalse, lodiav1alpha1.ReasonNotHeld},
	lodiav1alpha1.ConditionBackupReady:           {metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded},
	lodiav1alpha1.ConditionProgressing:           {metav1.ConditionFalse, lodiav1alpha1.ReasonIdle},
	lodiav1alpha1.ConditionReady:                 {metav1.ConditionTrue, lodiav1alpha1.ReasonReady},
	lodiav1alpha1.ConditionLoadBalancerReady:     {metav1.ConditionTrue, lodiav1alpha1.ReasonReady},
}

func conditions(cp *lodiav1alpha1.ControlPlane, changed map[string]state) []metav1.Condition {
	var out []metav1.Condition
	for i, conditionType := range conditionTypes {
		if conditionType == lodiav1alpha1.ConditionRoutesReady && cp.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) || conditionType == lodiav1alpha1.ConditionLoadBalancerReady && cp.Spec.Endpoint.LoadBalancer == nil {
			continue
		}
		s, ok := changed[conditionType]
		if !ok {
			s = healthy[conditionType]
		}
		out = append(out, metav1.Condition{
			Type: conditionType, Status: s.status, Reason: s.reason, Message: "the message of " + conditionType,
			ObservedGeneration: cp.Generation, LastTransitionTime: *ago(time.Duration(i+1) * time.Minute),
		})
	}
	return out
}

func controlPlane(name string, uid int) *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenants", UID: types.UID(fmt.Sprintf("00000000-0000-0000-0000-%012d", uid)), Generation: 1},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.38.1",
			Endpoint:   lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
}

func count(total, ready int32, updated ...int32) lodiav1alpha1.RolloutCount {
	c := lodiav1alpha1.RolloutCount{DesiredReplicas: new(total), ReadyReplicas: new(ready)}
	if len(updated) > 0 {
		c.UpdatedReplicas = &updated[0]
	}
	return c
}

func components(apiServer, controllerManager, scheduler lodiav1alpha1.RolloutCount) *lodiav1alpha1.ComponentsStatus {
	return &lodiav1alpha1.ComponentsStatus{
		APIServer:         lodiav1alpha1.ComponentStatus{RolloutCount: apiServer},
		ControllerManager: lodiav1alpha1.ComponentStatus{RolloutCount: controllerManager},
		Scheduler:         lodiav1alpha1.ComponentStatus{RolloutCount: scheduler},
	}
}

func datastore(members lodiav1alpha1.RolloutCount) lodiav1alpha1.DatastoreStatus {
	return lodiav1alpha1.DatastoreStatus{RolloutCount: members}
}

func steady(cp *lodiav1alpha1.ControlPlane, version string) {
	cp.Status.ObservedGeneration = new(cp.Generation)
	cp.Status.Conditions = conditions(cp, nil)
	cp.Status.Target = &lodiav1alpha1.Target{Version: version, OperatorRevision: running}
	cp.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Version: version}
	cp.Status.Components = components(count(1, 1, 1), count(1, 1, 1), count(1, 1, 1))
	cp.Status.Datastore = datastore(count(1, 1, 1))
	cp.Status.Nodes = lodiav1alpha1.NodesStatus{Count: lodiav1alpha1.Count{Total: new(int32(2)), Ready: new(int32(2))}}
	cp.Status.CertificatesNotAfter = &metav1.Time{Time: now.Add(90 * 24 * time.Hour)}
}

func gatewayHA(name string, uid int) *lodiav1alpha1.ControlPlane {
	cp := controlPlane(name, uid)
	cp.Generation = 3
	cp.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Zone"}
	cp.Spec.Endpoint = lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
		ParentRef: lodiav1alpha1.ParentReference{Name: "edge", Namespace: "gateways", SectionName: "tls"},
		Hostnames: lodiav1alpha1.GatewayHostnames{APIServer: lodiav1alpha1.Hostname("api." + name + ".example.com"), Konnectivity: lodiav1alpha1.Hostname("konnectivity." + name + ".example.com"), Tunnel: lodiav1alpha1.Hostname("tunnel." + name + ".example.com")},
	}}
	steady(cp, "v1.38.1")
	cp.Status.Conditions = conditions(cp, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionTrue, lodiav1alpha1.ReasonMaintaining}})
	cp.Status.Components = components(count(3, 3, 3), count(2, 2, 2), count(2, 2, 1))
	cp.Status.Datastore = datastore(count(3, 3, 3))
	cp.Status.Nodes = lodiav1alpha1.NodesStatus{Count: lodiav1alpha1.Count{Total: new(int32(5)), Ready: new(int32(4))}}
	cp.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{SlotAcquireTime: ago(10 * time.Minute)}
	return cp
}

func golden() []client.Object {
	fresh := controlPlane("fresh", 1)

	edge := gatewayHA("edge", 2)

	restored := controlPlane("restored", 3)
	restored.Spec.Endpoint = lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}
	restored.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "edge-before"}, Release: lodiav1alpha1.RestorePending}
	steady(restored, "v1.37.4")
	restored.Status.Conditions = conditions(restored, map[string]state{
		lodiav1alpha1.ConditionAddonsAvailable:    {metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending},
		lodiav1alpha1.ConditionControllersLeading: {metav1.ConditionFalse, lodiav1alpha1.ReasonAwaitingRelease},
		lodiav1alpha1.ConditionBackupReady:        {metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending},
		lodiav1alpha1.ConditionReady:              {metav1.ConditionFalse, lodiav1alpha1.ReasonAwaitingRelease},
	})
	restored.Status.Components = components(count(1, 1, 1), count(0, 0, 0), count(1, 1, 1))
	restored.Status.Nodes = lodiav1alpha1.NodesStatus{Count: lodiav1alpha1.Count{Total: new(int32(0)), Ready: new(int32(0))}, OutdatedKubelets: new(int32(0))}
	restored.Status.MemberRestore = lodiav1alpha1.MemberRestoreStatus{Member: "restored-etcd-0", DetectionTime: *ago(30 * time.Minute), From: lodiav1alpha1.MemberRestoreFromSnapshots}

	failed := controlPlane("failed", 4)
	failed.Generation = 2
	steady(failed, "v1.38.1")
	failed.Status.Conditions = conditions(failed, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionFalse, lodiav1alpha1.ReasonMaintenanceFailed}})
	failed.Status.Datastore = datastore(count(1, 1))
	failed.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{SlotAcquireTime: ago(3 * time.Hour)}
	failed.Status.MemberRestore = lodiav1alpha1.MemberRestoreStatus{Member: "failed-etcd-0", DetectionTime: *ago(2 * time.Hour), From: lodiav1alpha1.MemberRestoreFromEmpty, CompletionTime: ago(2 * time.Hour)}

	queued := controlPlane("queued", 5)
	steady(queued, "v1.38.1")
	queued.Status.Conditions = conditions(queued, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionFalse, lodiav1alpha1.ReasonFleetLimit}})
	queued.Status.Target.OperatorRevision = previous
	queued.Status.Target.ScheduleTime = ago(20 * time.Minute)

	upgrading := controlPlane("upgrading", 6)
	upgrading.Generation = 4
	steady(upgrading, "v1.37.4")
	upgrading.Status.Conditions = conditions(upgrading, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionTrue, lodiav1alpha1.ReasonUpgrading}})
	upgrading.Status.Target.Version = "v1.38.1"
	upgrading.Status.Kubernetes.Upgrade = lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepAddons, StartTime: *ago(40 * time.Minute)}
	upgrading.Status.Nodes.OutdatedKubelets = new(int32(2))

	paused := controlPlane("paused", 7)
	paused.Generation = 5
	paused.Spec.Paused = new(true)
	steady(paused, "v1.38.1")
	paused.Status.ObservedGeneration = new(int64(4))
	paused.Status.Conditions = conditions(paused, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionFalse, lodiav1alpha1.ReasonPaused}})
	paused.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{SlotAcquireTime: ago(2 * time.Hour)}

	starting := controlPlane("starting", 10)
	starting.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.ComponentStatus{RolloutCount: count(1, 0, 0)}}

	rolling := controlPlane("rolling", 11)
	rolling.Generation = 2
	steady(rolling, "v1.37.4")
	rolling.Status.Conditions = conditions(rolling, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionTrue, lodiav1alpha1.ReasonUpgrading}})
	rolling.Status.Target.Version = "v1.38.1"
	rolling.Status.Kubernetes.Upgrade = lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepAPIServer, StartTime: *ago(5 * time.Minute)}
	rolling.Status.Components = components(count(3, 2, 2), count(2, 1, 1), count(2, 2, 1))
	rolling.Status.Datastore = datastore(count(3, 2, 1))

	waiting := controlPlane("waiting", 12)
	steady(waiting, "v1.38.1")
	waiting.Status.Conditions = conditions(waiting, map[string]state{lodiav1alpha1.ConditionProgressing: {metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForWindow}})
	waiting.Status.Target.OperatorRevision = previous
	waiting.Status.Target.ScheduleTime = &metav1.Time{Time: beyondAnyClock}

	overdue := controlPlane("overdue", 13)
	overdue.Status.Target = &lodiav1alpha1.Target{Version: "v1.38.1", OperatorRevision: previous, ScheduleTime: ago(24 * time.Hour)}

	deleting := controlPlane("deleting", 9)
	deleting.DeletionTimestamp = ago(5 * time.Minute)
	deleting.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
	steady(deleting, "v1.38.1")
	deleting.Status.Conditions = conditions(deleting, map[string]state{lodiav1alpha1.ConditionReady: {metav1.ConditionFalse, lodiav1alpha1.ReasonDeleting}})

	aging := controlPlane("aging", 14)
	aging.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Version: "v1.36.10"}

	legacy := controlPlane("legacy", 15)
	legacy.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Version: "v1.34.9"}

	crowded := controlPlane("crowded", 16)
	steady(crowded, "v1.38.1")
	crowded.Status.Conditions = conditions(crowded, map[string]state{lodiav1alpha1.ConditionControllerManagerHeld: {metav1.ConditionFalse, lodiav1alpha1.ReasonTooManyNodes}})
	crowded.Status.Nodes = lodiav1alpha1.NodesStatus{Count: lodiav1alpha1.Count{Total: new(int32(5000)), Ready: new(int32(4990))}, Truncated: new(true)}

	tenants := []client.Object{fresh, edge, restored, failed, queued, upgrading, paused, starting, rolling, waiting, overdue, deleting, aging, legacy, crowded}
	return slices.Concat(tenants, goldenEtcds(tenants), []client.Object{
		rotation("edge", "edge-lost", lodiav1alpha1.RotationCredentialClusterCA, lodiav1alpha1.ReasonPrepared, nil),
		rotation("edge", "edge-week", lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.ReasonPrepared, new(int64(604800))),
		rotation("failed", "failed-month", lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.ReasonPrepared, nil),
		rotation("failed", "failed-month-named", lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.ReasonPrepared, new(int64(2592000))),
		rotation("failed", "failed-tokens", lodiav1alpha1.RotationCredentialServiceAccountKey, lodiav1alpha1.ReasonPrepared, new(int64(3600))),
		rotation("restored", "restored-leak", lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.ReasonCompleting, new(int64(0))),
		rotation("restored", "restored-over", lodiav1alpha1.RotationCredentialClusterCA, lodiav1alpha1.ReasonCompleted, nil),
		rotation("paused", "paused-week", lodiav1alpha1.RotationCredentialKubeletSigner, lodiav1alpha1.ReasonPaused, new(int64(604800))),
		&lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "fresh-untold", Namespace: "tenants"}, Spec: lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "fresh"}}},
	})
}

func rotation(cp, name string, credential lodiav1alpha1.RotationCredential, reason string, grace *int64) *lodiav1alpha1.CredentialRotation {
	status := metav1.ConditionFalse
	if reason == lodiav1alpha1.ReasonCompleted {
		status = metav1.ConditionTrue
	}
	return &lodiav1alpha1.CredentialRotation{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenants"},
		Spec:       lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp}, Credential: credential, GracePeriodSeconds: grace},
		Status: lodiav1alpha1.CredentialRotationStatus{
			Conditions:   []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: status, Reason: reason, Message: "the message of " + name, LastTransitionTime: *ago(time.Hour)}},
			GraceEndTime: &metav1.Time{Time: now.Add(7 * 24 * time.Hour)},
		},
	}
}

func goldenCounts(key types.NamespacedName, uid types.UID) (silent, counted int, ok bool) {
	counts := map[string]struct {
		uid             int
		silent, counted int
	}{"edge": {2, 1, 4}, "failed": {4, 0, 2}}
	c, ok := counts[key.Name]
	if !ok || key.Namespace != "tenants" || uid != controlPlane(key.Name, c.uid).UID {
		return 0, 0, false
	}
	return c.silent, c.counted, true
}
