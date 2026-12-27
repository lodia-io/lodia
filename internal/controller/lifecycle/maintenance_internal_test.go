// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/workloads"
)

const revisionC = "v1.2.0+cccc"

const settling = 45 * time.Second

var slotTaken = present.Add(-2 * time.Hour)

func held(change ...func(*facts)) facts {
	f := world{spec: "v1.37.1", target: "v1.37.1", revision: revisionA, reports: at("v1.37.1")}.facts()
	f.revision, f.limit, f.settling = revisionB, 5, settling
	f.rollouts[Etcd] = workloads.Rollout{Count: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(1)), ReadyReplicas: new(int32(1)), UpdatedReplicas: new(int32(1))}}
	reported(&f, revisionA)
	set(&f, metav1.Condition{Type: lodiav1alpha1.ConditionProgressing, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonIdle, ObservedGeneration: 3})
	set(&f, metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(present.Add(-time.Hour))})
	for _, c := range change {
		c(&f)
	}
	return f
}

func reported(f *facts, revision string) {
	for name := range f.rollouts {
		carrying(name, revision)(f)
	}
	if f.cp.Status.Addons != nil {
		f.cp.Status.Addons.OperatorRevision = revision
	}
}

func carrying(name, revision string) func(*facts) {
	return func(f *facts) {
		rollout := f.rollouts[name]
		rollout.Revision = revision
		f.rollouts[name] = rollout
	}
}

func etcdRolls(f *facts) {
	etcd := f.rollouts[Etcd]
	etcd.Count.UpdatedReplicas = nil
	f.rollouts[Etcd] = etcd
}

func ofThreeMembers(ready int32, updated *int32) func(*facts) {
	return func(f *facts) {
		etcd := f.rollouts[Etcd]
		etcd.Count = lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(3)), ReadyReplicas: &ready, UpdatedReplicas: updated}
		f.rollouts[Etcd] = etcd
	}
}

func upgradingAt(step lodiav1alpha1.UpgradeStep) func(*facts) {
	return func(f *facts) {
		f.cp.Spec.Version = "v1.38.1"
		f.cp.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Upgrade: lodiav1alpha1.UpgradeStatus{Step: step, StartTime: started}}
	}
}

func backupReadyFalse(reason string) func(*facts) {
	return condition(metav1.Condition{Type: lodiav1alpha1.ConditionBackupReady, Status: metav1.ConditionFalse, Reason: reason})
}

func withoutADeployment(component string) func(*facts) {
	return func(f *facts) { delete(f.rollouts, component) }
}

func set(f *facts, c metav1.Condition) {
	meta.RemoveStatusCondition(&f.cp.Status.Conditions, c.Type)
	f.cp.Status.Conditions = append(f.cp.Status.Conditions, c)
}

func reportsAll(revision string) func(*facts) { return func(f *facts) { reported(f, revision) } }

func endpointAt(host string) lodiav1alpha1.EndpointStatus {
	return lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: host, Port: 443},
		Konnectivity: lodiav1alpha1.HostPort{Host: host, Port: 8132},
		InCluster:    lodiav1alpha1.HostPort{Host: host, Port: 443},
	}
}

func endpoints(advertised, published string) func(*facts) {
	return func(f *facts) {
		api := f.rollouts[lodiav1alpha1.APIServerComponent]
		api.AdvertiseAddress = advertised
		f.rollouts[lodiav1alpha1.APIServerComponent] = api
		f.cp.Status.Endpoint = endpointAt(published)
	}
}

func konnectivityAt(host string) func(*facts) {
	return func(f *facts) { f.cp.Status.Endpoint.Konnectivity.Host = host }
}

func addonsAt(host string) func(*facts) {
	return func(f *facts) { f.cp.Status.Addons.Endpoint = endpointAt(host) }
}

func issuers(stepping bool) func(*facts) {
	return func(f *facts) {
		incoming := lodiav1alpha1.ServiceAccountIssuer{URL: "https://w.example.com"}
		if !stepping {
			incoming.StoppedSigningTime = &metav1.Time{Time: present.Add(-time.Hour)}
		}
		f.cp.Status.ServiceAccount.Issuers = []lodiav1alpha1.ServiceAccountIssuer{{URL: "https://s.example.com"}, incoming}
	}
}

func terminating(f *facts) {
	api := f.rollouts[lodiav1alpha1.APIServerComponent]
	api.Whole = false
	f.rollouts[lodiav1alpha1.APIServerComponent] = api
}

const stepping = "kube-apiserver: a change of ServiceAccount issuer is under way, https://s.example.com signing beside https://w.example.com"

func condition(c metav1.Condition) func(*facts) {
	if c.ObservedGeneration == 0 {
		c.ObservedGeneration = 3
	}
	return func(f *facts) { set(f, c) }
}

func progressingAs(reason string, generation int64) func(*facts) {
	status := progressingStatus(reason)
	return condition(metav1.Condition{Type: lodiav1alpha1.ConditionProgressing, Status: status, Reason: reason, ObservedGeneration: generation})
}

func slotted(reason string, generation int64) func(*facts) {
	return func(f *facts) {
		progressingAs(reason, generation)(f)
		if f.cp.Status.Maintenance == nil {
			f.cp.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{}
		}
		f.cp.Status.Maintenance.SlotAcquireTime = &metav1.Time{Time: slotTaken}
	}
}

func inWindow(begin, end, zone string) func(*facts) {
	return func(f *facts) {
		f.cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: begin, End: end, TimeZone: zone}}
	}
}

var closedWindow = inWindow("13:00", "14:00", "")

func requested(token string) func(*facts) {
	return func(f *facts) {
		f.cp.Annotations = map[string]string{lodiav1alpha1.MaintainRequestedAtAnnotation: token}
	}
}

func handled(token string) func(*facts) {
	return func(f *facts) {
		if f.cp.Status.Maintenance == nil {
			f.cp.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{}
		}
		f.cp.Status.Maintenance.LastHandled = token
	}
}

func settlingAt(at time.Time) func(*facts) {
	return func(f *facts) {
		if f.cp.Status.Maintenance == nil {
			f.cp.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{}
		}
		f.cp.Status.Maintenance.SettlingStartTime = &metav1.Time{Time: at}
	}
}

func scheduled(at time.Time) func(*facts) {
	return func(f *facts) { f.cp.Status.Target.ScheduleTime = &metav1.Time{Time: at} }
}

func running(revision string) func(*facts) { return func(f *facts) { f.revision = revision } }

func fleet(members ...member) func(*facts) { return func(f *facts) { f.fleet = members } }

func holding(namespace, name string) member {
	return member{slot: true, key: queueKey{namespace: namespace, name: name}}
}

func waiting(namespace, name string, since time.Time) member {
	return member{key: queueKey{scheduleTime: since, namespace: namespace, name: name}}
}

type granted struct {
	revision          string
	reason            string
	message           string
	scheduleTime      *time.Time
	lastHandled       string
	settlingStartTime *time.Time
	requeue           time.Duration
	takesSlot         bool
	slot              bool
}

func expectGrant(t *testing.T, f facts, want granted) *Decision {
	t.Helper()
	before := f.cp.DeepCopy()
	d := decide(f)
	if !equality.Semantic.DeepEqual(before, f.cp) {
		t.Errorf("decide changed its facts")
	}
	expectNoMoveAfter(t, f, d)
	target := lodiav1alpha1.Target{}
	if d.status.Target != nil {
		target = *d.status.Target
	}
	if target.OperatorRevision != want.revision {
		t.Errorf("target.operatorRevision is %q, want %q", target.OperatorRevision, want.revision)
	}
	switch {
	case want.scheduleTime == nil && target.ScheduleTime != nil:
		t.Errorf("target.scheduleTime is %s, want it absent", target.ScheduleTime)
	case want.scheduleTime != nil && (target.ScheduleTime == nil || !target.ScheduleTime.Time.Equal(*want.scheduleTime)):
		t.Errorf("target.scheduleTime is %v, want %s", target.ScheduleTime, want.scheduleTime)
	}
	m := lodiav1alpha1.MaintenanceStatus{}
	if d.status.Maintenance != nil {
		m = *d.status.Maintenance
	}
	if m.LastHandled != want.lastHandled {
		t.Errorf("maintenance.lastHandled is %q, want %q", m.LastHandled, want.lastHandled)
	}
	switch {
	case want.settlingStartTime == nil && m.SettlingStartTime != nil:
		t.Errorf("maintenance.settlingStartTime is %s, want it absent", m.SettlingStartTime)
	case want.settlingStartTime != nil && (m.SettlingStartTime == nil || !m.SettlingStartTime.Time.Equal(*want.settlingStartTime)):
		t.Errorf("maintenance.settlingStartTime is %v, want %s", m.SettlingStartTime, want.settlingStartTime)
	}
	if d.Again != want.requeue {
		t.Errorf("requeue after %s, want %s", d.Again, want.requeue)
	}
	if d.takesSlot != want.takesSlot {
		t.Errorf("takesSlot is %t, want %t", d.takesSlot, want.takesSlot)
	}
	slotAcquireTime := slotOf(before)
	if want.takesSlot {
		slotAcquireTime = &metav1.Time{Time: metav1.NewTime(f.now).Rfc3339Copy().Time}
	}
	switch {
	case !want.slot && m.SlotAcquireTime != nil:
		t.Errorf("maintenance.slotAcquireTime is %s, want it absent", m.SlotAcquireTime)
	case want.slot && (m.SlotAcquireTime == nil || slotAcquireTime == nil || !m.SlotAcquireTime.Equal(slotAcquireTime)):
		t.Errorf("maintenance.slotAcquireTime is %v, want %v", m.SlotAcquireTime, slotAcquireTime)
	}
	c := meta.FindStatusCondition(d.status.Conditions, lodiav1alpha1.ConditionProgressing)
	if c == nil || c.Reason != want.reason || c.Status != progressingStatus(want.reason) || c.ObservedGeneration != f.cp.Generation {
		t.Fatalf("Progressing is %+v, want %s %s at generation %d", c, progressingStatus(want.reason), want.reason, f.cp.Generation)
	}
	if want.message != "" && strings.Count(c.Message, want.message) != 1 {
		t.Errorf("Progressing's message is %q, want it to say %q once", c.Message, want.message)
	}
	return d
}

func TestTheGrantFollowsTheRulesInTheirOrder(t *testing.T) {
	long := strings.Repeat("x", 257)
	wide := strings.Repeat("é", 256)
	refused := metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the tenant refuses"}
	elsewhere := metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, Message: "ConfigMap kube-system/x exists and is not Lodia's"}
	applying := metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonApplying}
	waitingForAccess := metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForAccess, Message: "AccessReady is not True"}
	unreachable := metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused"}
	pastDeadline := metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, Message: "past the deadline"}
	refusedRender := metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every replica is ready; the API server refuses Deployment dev-kube-apiserver"}
	untriedRender := refusedBeforeHold(lodiav1alpha1.ConditionAPIServerReady, "every replica is ready; the next write of Deployment dev-kube-apiserver "+untried)
	noQuorum := metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonQuorumLost}
	full := metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonSpaceExceeded}
	caExpired := metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCAExpired}
	binding := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding}
	earlier := func(conditionType string) metav1.Condition {
		return metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: "Fine", ObservedGeneration: 2}
	}
	nodesNotListed := func(f *facts) { f.cp.Spec.Version, f.cp.Status.Nodes = "v1.38.1", lodiav1alpha1.NodesStatus{} }
	nextStart := time.Date(2026, 11, 9, 13, 0, 0, 0, time.UTC)
	nowSecond := now.Rfc3339Copy().Time
	for _, c := range []struct {
		name string
		f    facts
		want granted
	}{
		{"1: a new token is recorded with nothing pending", held(running(revisionA), requested("t1")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonIdle, lastHandled: "t1"}},
		{"1: a token over 256 characters is not handled, and the message says so", held(closedWindow, requested(long), handled("t0")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, message: "lodia.io/maintain-requested-at holds more than 256 characters and is not handled", scheduleTime: &nextStart, lastHandled: "t0", requeue: 30 * time.Minute}},
		{"1: a token of 256 characters of two bytes each is handled", held(closedWindow, requested(wide)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, lastHandled: wide}},
		{"1: TimeZoneUnsupported whenever a window is set, nothing pending", held(running(revisionA), inWindow("13:00", "14:00", "Mars/Olympus_Mons")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonTimeZoneUnsupported, message: "spec.maintenance.timeWindow.timeZone Mars/Olympus_Mons is no time zone that Lodia knows"}},
		{"2: nothing pending: nothing, whatever the window", held(running(revisionA), closedWindow),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonIdle}},
		{"2: a revision that cannot render a report is granted on no path, a token's neither", held(requested("t1"), func(f *facts) { f.cp.Status.Addons.Version = "v1.34.9" }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported, message: "and status.addons.version v1.34.9 is none of them", lastHandled: "t1"}},
		{"2: nor an owner's edit", held(progressingAs(lodiav1alpha1.ReasonIdle, 2), func(f *facts) { f.cp.Status.Components.Scheduler.Version = "v1.33.1" }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported, message: "status.components.scheduler.version v1.33.1"}},
		{"2: nor a tenant in a slot, which keeps it", held(slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Components.APIServer.Version = "v1.34.9" }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported, slot: true}},
		{"3: no target yet", held(closedWindow, func(f *facts) { f.cp.Status.Target = nil }),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"3: a target granted no revision yet", held(closedWindow, func(f *facts) { f.cp.Status.Target.OperatorRevision = "" }),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"3: an owner's edit under a hold, ahead of Progressing's generation", held(closedWindow, progressingAs(lodiav1alpha1.ReasonWaitingForWindow, 2)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"3: an owner's upgrade under way", held(closedWindow, func(f *facts) {
			f.cp.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Upgrade: lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepAddons, StartTime: started}}
			f.cp.Status.Addons.Version = "v1.37.0"
		}), granted{revision: revisionB, reason: lodiav1alpha1.ReasonUpgrading}},
		{"3: a token, whose grant is the owner's: no slot", held(closedWindow, requested("t1"), handled("t0")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, lastHandled: "t1"}},
		{"3: a tenant in its slot takes a new release at once and keeps the slot, the settling cleared", held(closedWindow, running(revisionC), reportsAll(revisionB), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }, slotted(lodiav1alpha1.ReasonMaintaining, 3), settlingAt(present.Add(-10*time.Second))),
			granted{revision: revisionC, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "not of operator revision " + revisionC + " yet: kube-apiserver, "}},
		{"3: a tenant whose change failed in its slot takes the running revision at once", held(closedWindow, slotted(lodiav1alpha1.ReasonMaintenanceFailed, 3)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true}},
		{"3: addons never applied in full", held(closedWindow, condition(waitingForAccess), func(f *facts) { f.cp.Status.Addons = nil }),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"3: not addons refused while the tenant lacks an object, a refusal rule 4 holds", held(closedWindow, condition(refused)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"}},
		{"3: not addons refused while the tenant serves", held(closedWindow, condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "the tenant refuses"})),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"}},
		{"3: not addons stopped on another owner's object, a refusal rule 4 holds", held(closedWindow, condition(elsewhere)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "AddonsApplied: ObjectsControlledElsewhere: ConfigMap kube-system/x exists and is not Lodia's"}},
		{"3: addons whose apply did not finish", held(closedWindow, condition(applying)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"3: a restored tenant whose controller manager is not released", held(closedWindow, func(f *facts) {
			f.cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "a-1"}}
			f.cp.Status.Components.ControllerManager.DesiredReplicas = new(int32(0))
		}), granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"3: not addons that wait with their version reported", held(closedWindow, condition(waitingForAccess)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"3: not a restored tenant whose controller manager runs", held(closedWindow, func(f *facts) {
			f.cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "a-1"}}
		}), granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"3: a token while a member of etcd is away", held(closedWindow, ofThreeMembers(2, new(int32(2))), requested("t1")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, lastHandled: "t1"}},
		{"3: a tenant in its slot while a member of etcd is away", held(closedWindow, ofThreeMembers(2, new(int32(2))), slotted(lodiav1alpha1.ReasonMaintaining, 3)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true}},
		{"3: an upgrade that has not moved the version", held(closedWindow, upgradingAt(lodiav1alpha1.UpgradeStepBackup)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonUpgrading}},
		{"3: not such an upgrade at its rehearsal while the bucket of a single etcd fails", held(upgradingAt(lodiav1alpha1.UpgradeStepRehearsal), func(f *facts) { f.rehearsals = 1 }, backupReadyFalse(lodiav1alpha1.ReasonBackupFailed)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUpgrading, message: "; operator revision " + revisionB + " waits until snapshots arrive in the bucket again"}},
		{"3: nor at its Backup", held(upgradingAt(lodiav1alpha1.UpgradeStepBackup), backupReadyFalse(lodiav1alpha1.ReasonBackupFailed)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUpgrading, message: "; operator revision " + revisionB + " waits until snapshots arrive in the bucket again"}},
		{"3: such an upgrade while the bucket of an etcd of three fails", held(closedWindow, upgradingAt(lodiav1alpha1.UpgradeStepBackup), ofThreeMembers(3, new(int32(3))), backupReadyFalse(lodiav1alpha1.ReasonBackupFailed)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonUpgrading}},
		{"3: an upgrade that has moved the version while the bucket of a single etcd fails", held(closedWindow, backupReadyFalse(lodiav1alpha1.ReasonBackupFailed), func(f *facts) {
			f.cp.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Upgrade: lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepAddons, StartTime: started}}
			f.cp.Status.Addons.Version = "v1.37.0"
		}), granted{revision: revisionB, reason: lodiav1alpha1.ReasonUpgrading}},
		{"3: a token while the bucket of a single etcd fails", held(backupReadyFalse(lodiav1alpha1.ReasonBackupFailed), requested("t1")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, lastHandled: "t1"}},
		{"4: Unsupported is the owner's to fix", held(func(f *facts) { f.cp.Spec.Version = "v1.99.0" }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported, message: "spec.version v1.99.0"}},
		{"4: so is Failed", held(condition(pastDeadline), carrying(lodiav1alpha1.SchedulerComponent, revisionC)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "past the deadline"}},
		{"5: an endpoint that moved past the one the API server is rendered for, at once outside the window", held(closedWindow, endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: an endpoint that moved past the one the tenant is rendered for, the API server's at it", held(closedWindow, endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: konnectivity's part alone moved past the one the tenant is rendered for", held(closedWindow, endpoints("203.0.113.10", "203.0.113.10"), addonsAt("203.0.113.10"), konnectivityAt("203.0.113.21")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: not konnectivity's part alone while the tenant is rendered for none, since the API server holds nothing of it", held(closedWindow, endpoints("203.0.113.10", "203.0.113.10"), konnectivityAt("203.0.113.21")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: the same with the tenant's at it and the API server's not", held(closedWindow, endpoints("203.0.113.10", "203.0.113.20"), addonsAt("203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: the tenant's alone, while the API server has no Deployment", held(closedWindow, endpoints("", "203.0.113.20"), withoutADeployment(lodiav1alpha1.APIServerComponent), addonsAt("203.0.113.10")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: not the tenant's while a refusal holds the grant", held(closedWindow, condition(refused), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"}},
		{"5: not an endpoint that moved while a refusal holds the grant", held(closedWindow, condition(refused), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"}},
		{"5: nor while the API server's render is refused", held(closedWindow, condition(refusedRender), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the API server refuses Deployment dev-kube-apiserver"}},
		{"5: nor under RefusedBeforeHold, which rule 4 passes over", held(closedWindow, condition(untriedRender), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: untried + "; operator revision " + revisionB + " waits for the maintenance window", scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: nor under Failed from a rollout past its deadline", held(closedWindow, condition(pastDeadline), endpoints("203.0.113.10", "203.0.113.20"), carrying(lodiav1alpha1.SchedulerComponent, revisionC)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "past the deadline"}},
		{"5: the same once the rollout is not past its deadline", held(closedWindow, endpoints("203.0.113.10", "203.0.113.20"), carrying(lodiav1alpha1.SchedulerComponent, revisionC)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: a rollout past its deadline at rest, which rule 4 does not count", held(closedWindow, condition(pastDeadline), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonFailed, message: "past the deadline"}},
		{"5: before Ready", held(closedWindow, condition(unreachable), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: before the wait for the bucket of a single etcd", held(closedWindow, backupReadyFalse(lodiav1alpha1.ReasonBackupFailed), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: before TimeZoneUnsupported", held(inWindow("13:00", "14:00", "Mars/Olympus_Mons"), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonTimeZoneUnsupported}},
		{"5: after rule 4's Unsupported", held(closedWindow, endpoints("203.0.113.10", "203.0.113.20"), func(f *facts) { f.cp.Spec.Version = "v1.99.0" }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported, message: "spec.version v1.99.0"}},
		{"5: after rule 2", held(closedWindow, endpoints("203.0.113.10", "203.0.113.20"), func(f *facts) { f.cp.Status.Addons.Version = "v1.34.9" }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported, message: "and status.addons.version v1.34.9 is none of them"}},
		{"5: not an endpoint the API server is rendered for", held(closedWindow, endpoints("203.0.113.10", "203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not an endpoint the API server and the tenant are rendered for", held(closedWindow, endpoints("203.0.113.10", "203.0.113.10"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not an endpoint while the API server has no Deployment, which a held pass makes for it", held(closedWindow, endpoints("", "203.0.113.20"), withoutADeployment(lodiav1alpha1.APIServerComponent)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "kube-apiserver: its updated replicas are not reported yet", scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not an endpoint before there is any Deployment", held(closedWindow, endpoints("", "203.0.113.20"), func(f *facts) { f.cp.Status.Components, f.rollouts = nil, nil }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not the API server's while its Deployment waits for DatastoreReady", held(closedWindow, condition(noQuorum), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: the API server's while the etcd is full, on which its Deployment is written", held(closedWindow, condition(full), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: the API server's while DatastoreReady describes an earlier generation", held(closedWindow, condition(earlier(lodiav1alpha1.ConditionDatastoreReady)), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonLatestGenerationNotObserved}},
		{"5: nor while it waits for CertificatesReady", held(closedWindow, condition(caExpired), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: nor while CertificatesReady describes an earlier generation", held(closedWindow, condition(earlier(lodiav1alpha1.ConditionCertificatesReady)), endpoints("203.0.113.10", "203.0.113.20")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonLatestGenerationNotObserved, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: the tenant's while the API server's Deployment waits for CertificatesReady", held(closedWindow, condition(caExpired), endpoints("203.0.113.10", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: not the tenant's while the etcd has no quorum", held(closedWindow, condition(noQuorum), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: nor while the etcd is full, which takes no write of Tenant's", held(closedWindow, condition(full), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: the tenant's while DatastoreReady describes an earlier generation", held(closedWindow, condition(earlier(lodiav1alpha1.ConditionDatastoreReady)), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonLatestGenerationNotObserved}},
		{"5: not the tenant's while Tenant waits for AccessReady", held(closedWindow, condition(binding), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: nor while AccessReady describes an earlier generation", held(closedWindow, condition(earlier(lodiav1alpha1.ConditionAccessReady)), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonLatestGenerationNotObserved, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: nor while it waits for a Secret", held(closedWindow, condition(waitingForAccess), endpoints("203.0.113.20", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: the API server's while Tenant waits", held(closedWindow, condition(binding), endpoints("203.0.113.10", "203.0.113.20"), addonsAt("203.0.113.10")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"5: a change of issuer whose second step may be due, at once outside the window", held(closedWindow, issuers(true)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, message: stepping}},
		{"5: not a change of issuer once its entries are stamped", held(closedWindow, issuers(false)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not a change of issuer while another component rolls", held(closedWindow, issuers(true), func(f *facts) { *f.cp.Status.Components.Scheduler.UpdatedReplicas = 0 }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "kube-scheduler: 0 of", scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not a change of issuer while a pod of the API server's older template terminates", held(closedWindow, issuers(true), terminating),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: stepping, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: not a change of issuer while the Deployments wait for CertificatesReady", held(closedWindow, issuers(true), condition(caExpired)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: stepping, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"5: nor a change of issuer over a refusal", held(closedWindow, issuers(true), condition(refused)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"}},
		{"5: nor a change of issuer over RefusedBeforeHold", held(closedWindow, issuers(true), condition(untriedRender)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: untried, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"6: TimeZoneUnsupported: no grant and no scheduleTime", held(inWindow("13:00", "14:00", "Mars/Olympus_Mons")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonTimeZoneUnsupported}},
		{"6: RefusedBeforeHold comes before an unknown zone, which holds the grant and ends the message", held(inWindow("13:00", "14:00", "Mars/Olympus_Mons"), condition(untriedRender)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: untried + "; spec.maintenance.timeWindow.timeZone Mars/Olympus_Mons is no time zone that Lodia knows"}},
		{"6: a closed window: WaitingForWindow, scheduleTime its next start", held(closedWindow),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, message: "waits for the maintenance window 13:00-14:00 UTC, which opens at 2026-11-09T13:00:00Z", scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"6: a window that opens in more than an hour is looked at again in one", held(inWindow("20:00", "21:00", "Europe/Kyiv")),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: new(time.Date(2026, 11, 9, 18, 0, 0, 0, time.UTC)), requeue: time.Hour}},
		{"6: an Etcd created under the hold carries the running revision, which is not rolling", held(closedWindow, carrying(Etcd, revisionB)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"6: what rolls comes before the wait, which keeps its scheduleTime", held(closedWindow, func(f *facts) { *f.cp.Status.Components.APIServer.UpdatedReplicas = 0 }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "kube-apiserver: 0 of 1 replicas updated; operator revision " + revisionB + " waits for the maintenance window", scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"6: so does a minor step that waits", held(closedWindow, nodesNotListed),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForNodes, message: "the nodes are not listed yet; operator revision " + revisionB + " waits for the maintenance window", scheduleTime: &nextStart, requeue: 30 * time.Minute}},
		{"7: not Ready in an open window: Ready's reason", held(inWindow("12:00", "13:00", ""), condition(unreachable)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonExternalProbeFailed, message: "operator revision " + revisionB + " waits until the ControlPlane is Ready: Reachable: api: refused"}},
		{"7: Ready's reason before a cause standing on an input of Ready", held(inWindow("12:00", "13:00", ""), condition(pastDeadline), condition(unreachable)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonExternalProbeFailed, message: "Reachable: api: refused"}},
		{"7: not Ready beside a minor step that waits", held(condition(unreachable), nodesNotListed),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForNodes, message: "the nodes are not listed yet; operator revision " + revisionB + " waits until the ControlPlane is Ready: Reachable: api: refused"}},
		{"7: Ready True at an earlier generation counts", held(func(f *facts) {
			f.cp.Generation = 4
			for i := range f.cp.Status.Conditions {
				f.cp.Status.Conditions[i].ObservedGeneration = 3
			}
			meta.FindStatusCondition(f.cp.Status.Conditions, lodiav1alpha1.ConditionProgressing).ObservedGeneration = 4
		}), granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, takesSlot: true}},
		{"7: AddonsApplied waiting at an earlier generation with AccessReady True is left out", held(condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForAccess, ObservedGeneration: 2})),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, takesSlot: true}},
		{"7: so is AddonsApplied WaitingForTarget", held(condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForTarget})),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true}},
		{"7: but not without AccessReady", held(condition(waitingForAccess), condition(metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding, Message: "not confirmed"})),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonBinding, message: "AccessReady: not confirmed"}},
		{"7: a member of etcd is away", held(ofThreeMembers(2, new(int32(2)))),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "etcd: 2 of 3 members updated; operator revision " + revisionB + " waits until every member of etcd is ready and updated"}},
		{"7: beside a token over 256 characters", held(ofThreeMembers(2, new(int32(2))), requested(long)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "holds more than 256 characters and is not handled; operator revision " + revisionB + " waits until every member of etcd is ready and updated"}},
		{"7: every member of etcd is ready, and the roll under way has two to go", held(ofThreeMembers(3, new(int32(1)))),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "etcd: 1 of 3 members updated; operator revision " + revisionB + " waits until every member of etcd is ready and updated"}},
		{"7: every member of etcd is ready", held(ofThreeMembers(3, new(int32(3)))),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, takesSlot: true}},
		{"7: every member of etcd is ready, and etcd-druid has a request to serve", held(ofThreeMembers(3, nil)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "etcd: its updated members are not reported yet; operator revision " + revisionB + " waits until every member of etcd is ready and updated"}},
		{"7: the only member of etcd is ready and does not count as updated", held(func(f *facts) { *f.rollouts[Etcd].Count.UpdatedReplicas = 0 }),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "etcd: 0 of 1 members updated", takesSlot: true}},
		{"7: the bucket of a single etcd fails", held(backupReadyFalse(lodiav1alpha1.ReasonBackupFailed)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonBackupFailed, message: "operator revision " + revisionB + " waits until snapshots arrive in the bucket again, since an etcd of one member starts only while the bucket answers: mend the bucket, or give the annotation lodia.io/maintain-requested-at a new value"}},
		{"7: the bucket of a single etcd fails beside a minor step that waits", held(backupReadyFalse(lodiav1alpha1.ReasonBackupFailed), nodesNotListed),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForNodes, message: "the nodes are not listed yet; operator revision " + revisionB + " waits until snapshots arrive in the bucket again"}},
		{"7: the bucket of an etcd of three fails", held(ofThreeMembers(3, new(int32(3))), backupReadyFalse(lodiav1alpha1.ReasonBackupFailed)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, takesSlot: true}},
		{"7: the bucket of a single etcd answers, and no restore from it succeeds", held(backupReadyFalse(lodiav1alpha1.ReasonRehearsalFailed)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, takesSlot: true}},
		{"8: a free slot: Maintaining in the same apply as the grant", held(inWindow("12:00", "13:00", "")),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "the change Lodia started rolls: not of operator revision " + revisionB + " yet: kube-apiserver, ", takesSlot: true}},
		{"8: no slot: FleetLimit, scheduleTime when it became eligible", held(fleet(holding("a", "a"), holding("b", "b")), func(f *facts) { f.limit = 2 }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, message: "one of the fleet's 2 slots", scheduleTime: &nowSecond, requeue: 30 * time.Second}},
		{"8: no slot beside a minor step that waits", held(fleet(holding("a", "a")), func(f *facts) { f.limit = 1 }, nodesNotListed),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForNodes, message: "the nodes are not listed yet; operator revision " + revisionB + " waits for one of the fleet's 1 slots", scheduleTime: &nowSecond, requeue: 30 * time.Second}},
		{"8: a fleet that could not be read has no free slot", held(func(f *facts) { f.unread = true }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &nowSecond, requeue: 30 * time.Second}},
		{"8: nor does it take the slot a tenant has", held(slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.unread = true }),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true}},
		{"8: FleetLimit keeps its scheduleTime while it waits", held(fleet(holding("a", "a")), scheduled(present.Add(-time.Hour)), progressingAs(lodiav1alpha1.ReasonFleetLimit, 3), func(f *facts) { f.limit = 1 }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: new(present.Add(-time.Hour)), requeue: 30 * time.Second}},
		{"8: the window's start, kept from the wait, is when it became eligible", held(fleet(holding("a", "a")), inWindow("12:00", "13:00", ""), scheduled(time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)), func(f *facts) { f.limit = 1 }),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: new(time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)), requeue: 30 * time.Second}},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectGrant(t, c.f, c.want)
		})
	}
}

func TestARefusalAHeldTrialFindsHoldsTheGrantWhateverItsStatus(t *testing.T) {
	const triedDNS = "a dry run shows that the tenant would refuse the next write of Deployment kube-system/coredns: injected"
	const triedScheduler = "a dry run shows that the API server would refuse the next write of Deployment dev-kube-scheduler: injected"
	api := func(status metav1.ConditionStatus, reason, message string) func(*facts) {
		return condition(metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: status, Reason: reason, Message: message})
	}
	addons := func(status metav1.ConditionStatus) func(*facts) {
		return condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: status, Reason: lodiav1alpha1.ReasonRefused, Message: triedDNS})
	}
	for _, c := range []struct {
		name string
		f    facts
		want granted
	}{
		{"Tenant's trial over a wait, the inventory not whole", held(closedWindow, addons(metav1.ConditionFalse)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "AddonsApplied: Refused: " + triedDNS}},
		{"Tenant's trial over what serves", held(closedWindow, addons(metav1.ConditionTrue)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "AddonsApplied: Refused: " + triedDNS}},
		{"the builder's trial over what serves", held(closedWindow, api(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, "every replica is ready; "+triedScheduler)),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "APIServerReady: Refused: every replica is ready; " + triedScheduler}},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectGrant(t, c.f, c.want)
		})
	}
}

func ranAt(revision string) func(*facts) {
	return func(f *facts) { f.cp.Status.OperatorRevision = revision }
}

func grantedB(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }

func apiServerRolls(f *facts) { *f.cp.Status.Components.APIServer.UpdatedReplicas = 0 }

func TestOperatorRevisionIsTheLastThatEveryPartRanWhole(t *testing.T) {
	for _, c := range []struct {
		name string
		f    facts
		want string
	}{
		{"every part carries the granted one and is whole", held(running(revisionA)), revisionA},
		{"the grant of a release takes it out", held(ranAt(revisionA)), ""},
		{"so does the grant of the way back", held(ranAt(revisionB), grantedB, reportsAll(revisionB), running(revisionA)), ""},
		{"on the way back to the last one it stays out while a part carries the release", held(grantedB, carrying(lodiav1alpha1.APIServerComponent, revisionB), running(revisionA)), ""},
		{"and while a part rolls", held(grantedB, apiServerRolls, running(revisionA)), ""},
		{"a wait for the grant keeps it", held(ranAt(revisionA), closedWindow), revisionA},
		{"so does a part that a held pass makes", held(ranAt(revisionA), closedWindow, carrying(lodiav1alpha1.SchedulerComponent, revisionB)), revisionA},
		{"an owner's edit that rolls keeps it", held(ranAt(revisionA), running(revisionA), apiServerRolls), revisionA},
		{"a rollout under way after the grant", held(running(revisionA), apiServerRolls), ""},
		{"a component that carries another", held(running(revisionA), carrying(lodiav1alpha1.ControllerManagerComponent, revisionC)), ""},
		{"a component without a Deployment", held(running(revisionA), withoutADeployment(lodiav1alpha1.SchedulerComponent)), ""},
		{"addons that carry another", held(running(revisionA), func(f *facts) { f.cp.Status.Addons.OperatorRevision = revisionC }), ""},
		{"no addons yet", held(running(revisionA), func(f *facts) { f.cp.Status.Addons = nil }), ""},
		{"an etcd that carries another", held(running(revisionA), carrying(Etcd, revisionC)), ""},
		{"an etcd whose members do not all run it", held(running(revisionA), etcdRolls), ""},
		{"no etcd yet", held(running(revisionA), func(f *facts) { delete(f.rollouts, Etcd) }), ""},
		{"a pause keeps it", held(ranAt(revisionA), func(f *facts) { f.cp.Spec.Paused = new(true) }), revisionA},
		{"a deletion keeps it", held(ranAt(revisionA), func(f *facts) { f.cp.DeletionTimestamp = &started }), revisionA},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := decide(c.f).status.OperatorRevision; got != c.want {
				t.Errorf("status.operatorRevision is %q, want %q", got, c.want)
			}
		})
	}
}

func TestAnOwnersEditThatStallsRollsOutAndAReleaseThatDoesFails(t *testing.T) {
	stalled := condition(metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, Message: "past the deadline"})
	expectGrant(t, held(ranAt(revisionA), running(revisionA), apiServerRolls, stalled),
		granted{revision: revisionA, reason: lodiav1alpha1.ReasonRollingOut, message: "kube-apiserver: 0 of 1 replicas updated"})
	expectGrant(t, held(grantedB, carrying(lodiav1alpha1.APIServerComponent, revisionB), apiServerRolls, stalled),
		granted{revision: revisionB, reason: lodiav1alpha1.ReasonFailed, message: "past the deadline"})
}

func TestRuleSevenWaitsWhileReadyIsUnknown(t *testing.T) {
	for _, c := range []struct {
		name    string
		change  func(*facts)
		message string
	}{
		{"an input of Ready missing", func(f *facts) {
			meta.RemoveStatusCondition(&f.cp.Status.Conditions, lodiav1alpha1.ConditionControllersLeading)
		}, "Ready is Unknown: LatestGenerationNotObserved: ControllersLeading is not reported for generation 3"},
		{"an input on its writer's first pass", condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonReconciling, Message: "the first pass has not finished"}),
			"Ready is Unknown: Reconciling: Reachable: the first pass has not finished"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectGrant(t, held(scheduled(present.Add(-time.Minute)), c.change), granted{revision: revisionA, reason: lodiav1alpha1.ReasonWaitingForReady, message: c.message})
		})
	}
}

func TestTheQueueForASlot(t *testing.T) {
	before, after := present.Add(-time.Minute), present.Add(time.Minute)
	for _, c := range []struct {
		name  string
		limit int
		fleet []member
		free  bool
	}{
		{"an empty fleet", 1, nil, true},
		{"used slots count", 2, []member{holding("a", "a"), holding("b", "b")}, false},
		{"tenants queued earlier count", 2, []member{holding("a", "a"), waiting("b", "b", before)}, false},
		{"tenants queued later do not", 2, []member{holding("a", "a"), waiting("b", "b", after)}, true},
		{"at the same time, an earlier namespace counts", 1, []member{waiting("da", "zz", present)}, false},
		{"at the same time, a later namespace does not", 1, []member{waiting("tz", "aa", present)}, true},
		{"at the same time and namespace, an earlier name counts", 1, []member{waiting("team", "cp", present)}, false},
		{"at the same time and namespace, a later name does not", 1, []member{waiting("team", "eve", present)}, true},
		{"used and queued add up below the limit", 3, []member{holding("a", "a"), waiting("b", "b", before), waiting("c", "c", after)}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := facts{cp: world{spec: "v1.37.1"}.controlPlane(), fleet: c.fleet, limit: c.limit, now: present}
			if got := f.free(queueKey{scheduleTime: present, namespace: "team", name: "dev"}); got != c.free {
				t.Errorf("free is %t, want %t", got, c.free)
			}
		})
	}
	t.Run("the key is the pass's now until a scheduleTime is written", func(t *testing.T) {
		f := held()
		if got := f.key(); !got.scheduleTime.Equal(now.Rfc3339Copy().Time) || got.namespace != "team" || got.name != "dev" {
			t.Errorf("the key is %+v", got)
		}
		scheduled(before)(&f)
		if got := f.key(); !got.scheduleTime.Equal(before) {
			t.Errorf("the key is %+v, want the scheduleTime %s", got, before)
		}
		scheduled(after)(&f)
		if got := f.key(); !got.scheduleTime.Equal(now.Rfc3339Copy().Time) {
			t.Errorf("the key is %+v, want now, since the scheduleTime %s is a window's next start", got, after)
		}
	})
}

func TestTheFleetCountsSlotsPausedOrNotAndQueuesOthersNotPaused(t *testing.T) {
	cp := world{spec: "v1.37.1"}.controlPlane()
	type other struct {
		name, reason           string
		scheduleTime           time.Time
		slot, paused, deleting bool
	}
	tenant := func(o other) lodiav1alpha1.ControlPlane {
		c := lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: o.name, Generation: 2}, Spec: lodiav1alpha1.ControlPlaneSpec{Paused: new(o.paused)}}
		if o.name == "dev" {
			c.Namespace = "team"
		}
		if o.reason != "" {
			c.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionProgressing, Reason: o.reason, ObservedGeneration: 2}}
		}
		if o.slot {
			c.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{SlotAcquireTime: &metav1.Time{Time: slotTaken}}
		}
		if !o.scheduleTime.IsZero() {
			c.Status.Target = &lodiav1alpha1.Target{ScheduleTime: &metav1.Time{Time: o.scheduleTime}}
		}
		if o.deleting {
			c.DeletionTimestamp = &started
		}
		return c
	}
	var cps []lodiav1alpha1.ControlPlane
	for _, o := range []other{
		{name: "dev", reason: lodiav1alpha1.ReasonMaintaining, slot: true},
		{name: "maintaining", reason: lodiav1alpha1.ReasonMaintaining, slot: true},
		{name: "failed", reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true},
		{name: "zone", reason: lodiav1alpha1.ReasonTimeZoneUnsupported, slot: true},
		{name: "edited", reason: lodiav1alpha1.ReasonLatestGenerationNotObserved, slot: true},
		{name: "paused-in-a-slot", reason: lodiav1alpha1.ReasonPaused, slot: true, scheduleTime: present.Add(-time.Minute), paused: true},
		{name: "queued", reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: present.Add(-time.Minute)},
		{name: "rolling", reason: lodiav1alpha1.ReasonRollingOut, scheduleTime: present.Add(-time.Minute)},
		{name: "opening", reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: present},
		{name: "later", reason: lodiav1alpha1.ReasonWaitingForWindow, scheduleTime: present.Add(time.Second)},
		{name: "paused", reason: lodiav1alpha1.ReasonPaused, scheduleTime: present.Add(-time.Minute), paused: true},
		{name: "deleted", reason: lodiav1alpha1.ReasonMaintaining, slot: true, deleting: true},
		{name: "deleted-queued", reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: present.Add(-time.Minute), deleting: true},
		{name: "idle", reason: lodiav1alpha1.ReasonIdle},
		{name: "new"},
	} {
		cps = append(cps, tenant(o))
	}
	var names []string
	for _, m := range fleetOf(cps, cp, present) {
		names = append(names, fmt.Sprintf("%s %t %s", m.key.name, m.slot, m.key.scheduleTime.Format(time.TimeOnly)))
	}
	if got, want := strings.Join(names, ", "), "maintaining true 00:00:00, failed true 00:00:00, zone true 00:00:00, edited true 00:00:00, paused-in-a-slot true 00:00:00, queued false 12:29:00, rolling false 12:29:00, opening false 12:30:00"; got != want {
		t.Errorf("the fleet counts %s, want %s", got, want)
	}
}

func TestAChangeInASlotSettles(t *testing.T) {
	inSlot := slotted(lodiav1alpha1.ReasonMaintaining, 3)
	tenSecondsAgo := present.Add(-10 * time.Second)
	notReady := []func(*facts){
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused"}),
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(present.Add(-time.Hour))}),
	}
	nowSecond := now.Rfc3339Copy().Time
	for _, c := range []struct {
		name string
		f    facts
		want granted
	}{
		{"Maintaining while it rolls, with no settlingStartTime", held(inSlot, grantedB),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "not of operator revision " + revisionB + " yet: kube-apiserver, kube-controller-manager, kube-scheduler, the addons, etcd"}},
		{"rolled out: settlingStartTime written now, and a pass at S", held(inSlot, grantedB, reportsAll(revisionB)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "keeps its slot of the fleet until 2026-11-09T12:30:45Z", settlingStartTime: &nowSecond, requeue: settling}},
		{"settlingStartTime kept, and the pass at what is left of S", held(inSlot, grantedB, reportsAll(revisionB), settlingAt(tenSecondsAgo)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: &tenSecondsAgo, requeue: settling - 10*time.Second}},
		{"Idle after S with Ready True, settlingStartTime removed and the slot free", held(inSlot, grantedB, reportsAll(revisionB), settlingAt(present.Add(-settling))),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonIdle}},
		{"MaintenanceFailed after S with Ready not True, keeping the slot", held(append([]func(*facts){inSlot, grantedB, reportsAll(revisionB), settlingAt(present.Add(-settling))}, notReady...)...),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: "Ready is not True 45s after the change Lodia started rolled out: ExternalProbeFailed: Reachable: api: refused", settlingStartTime: new(present.Add(-settling))}},
		{"MaintenanceFailed after S with Ready Unknown, keeping the slot", held(inSlot, grantedB, reportsAll(revisionB), settlingAt(present.Add(-settling)),
			func(f *facts) {
				meta.RemoveStatusCondition(&f.cp.Status.Conditions, lodiav1alpha1.ConditionControllersLeading)
			},
			condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonLatestGenerationNotObserved, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(present.Add(-time.Hour))})),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: "Ready is not True 45s after the change Lodia started rolled out: LatestGenerationNotObserved: ControllersLeading is not reported for generation 3", settlingStartTime: new(present.Add(-settling))}},
		{"Maintaining within S with Ready not True", held(append([]func(*facts){inSlot, grantedB, reportsAll(revisionB), settlingAt(tenSecondsAgo)}, notReady...)...),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: &tenSecondsAgo, requeue: settling - 10*time.Second}},
		{"Ready coming back restarts S from now, the write's transition", held(slotted(lodiav1alpha1.ReasonMaintenanceFailed, 3), grantedB, reportsAll(revisionB), settlingAt(present.Add(-time.Hour)), notReady[1]),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: new(present.Add(-time.Hour)), requeue: settling}},
		{"S runs from Ready's later transition", held(inSlot, grantedB, reportsAll(revisionB), settlingAt(present.Add(-time.Hour)), condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(tenSecondsAgo)})),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: new(present.Add(-time.Hour)), requeue: settling - 10*time.Second}},
		{"a change of issuer keeps it rolling between its two steps", held(inSlot, grantedB, reportsAll(revisionB), issuers(true)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "the change Lodia started rolls: " + stepping}},
		{"etcd not at the granted revision keeps it rolling", held(inSlot, grantedB, reportsAll(revisionB), carrying(Etcd, revisionA)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "not of operator revision " + revisionB + " yet: etcd"}},
		{"rolling again removes settlingStartTime", held(inSlot, grantedB, reportsAll(revisionB), settlingAt(tenSecondsAgo), etcdRolls),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, message: "etcd: its updated members are not reported yet"}},
		{"an owner's edit keeps the slot and settlingStartTime", held(slotted(lodiav1alpha1.ReasonMaintaining, 2), grantedB, reportsAll(revisionB), settlingAt(tenSecondsAgo)),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: &tenSecondsAgo, requeue: settling - 10*time.Second}},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectGrant(t, c.f, c.want)
		})
	}
	for _, cause := range []metav1.Condition{
		{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "refused"},
		{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, Message: "kept elsewhere"},
		{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, Message: "available, past the deadline"},
		{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, Message: "unavailable, past the deadline"},
	} {
		t.Run("MaintenanceFailed on "+cause.Reason+" "+string(cause.Status)+", rolling or rolled out, keeping the slot", func(t *testing.T) {
			expectGrant(t, held(inSlot, grantedB, condition(cause)), granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: cause.Message})
			expectGrant(t, held(inSlot, grantedB, reportsAll(revisionB), settlingAt(tenSecondsAgo), condition(cause)),
				granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: cause.Message, settlingStartTime: &tenSecondsAgo})
		})
	}
}

func TestAGrantWithNothingLeftToRollSettlesFromTheNextDecision(t *testing.T) {
	nowSecond := now.Rfc3339Copy().Time
	f := held(slotted(lodiav1alpha1.ReasonMaintenanceFailed, 3), running(revisionC), reportsAll(revisionC), settlingAt(present.Add(-time.Hour)))
	d := decide(f)
	if m := d.status.Maintenance; m == nil || m.SettlingStartTime != nil || m.SlotAcquireTime == nil {
		t.Errorf("the grant leaves maintenance %+v, want the slot and no settlingStartTime", m)
	}
	adopt(f.cp, d)
	expectGrant(t, f, granted{revision: revisionC, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: &nowSecond, requeue: settling})
}

func TestTheOriginIsKeptAcrossPassesAtOneGeneration(t *testing.T) {
	f := held(inWindow("12:00", "13:00", ""))
	d := expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, takesSlot: true})
	adopt(f.cp, d)
	f.cp.Spec.Maintenance.TimeWindow = lodiav1alpha1.MaintenanceWindow{Begin: "13:00", End: "14:00"}
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true})
	reported(&f, revisionB)
	d = expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true, settlingStartTime: new(now.Rfc3339Copy().Time), requeue: settling})
	adopt(f.cp, d)
	f.now = present.Add(settling)
	d = expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonIdle})
	adopt(f.cp, d)
	if again := decide(f); changes(again, f.cp) || again.Again != 0 {
		t.Errorf("a pass after the slot was freed still changes something or requeues: %+v", again)
	}
}

func TestProgressingOrderWithMaintenance(t *testing.T) {
	inSlot := slotted(lodiav1alpha1.ReasonMaintaining, 3)
	grantedB := func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }
	refused := condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused})
	for _, c := range []struct {
		name string
		f    facts
		want string
	}{
		{"Paused before Maintaining", held(inSlot, grantedB, func(f *facts) { f.cp.Spec.Paused = new(true) }), lodiav1alpha1.ReasonPaused},
		{"Unsupported before MaintenanceFailed", held(inSlot, grantedB, refused, func(f *facts) { f.cp.Spec.Version = "v1.99.0" }), lodiav1alpha1.ReasonUnsupported},
		{"MaintenanceFailed before TimeZoneUnsupported", held(inSlot, grantedB, refused, inWindow("12:00", "13:00", "Mars/Olympus_Mons")), lodiav1alpha1.ReasonMaintenanceFailed},
		{"TimeZoneUnsupported before Maintaining", held(inSlot, grantedB, inWindow("12:00", "13:00", "Mars/Olympus_Mons")), lodiav1alpha1.ReasonTimeZoneUnsupported},
		{"Maintaining before a preflight", held(inSlot, grantedB, func(f *facts) {
			f.cp.Status.Target.Version = "v1.36.6"
			for _, c := range []*lodiav1alpha1.ComponentStatus{&f.cp.Status.Components.APIServer.ComponentStatus, &f.cp.Status.Components.ControllerManager, &f.cp.Status.Components.Scheduler} {
				c.Version = "v1.36.6"
			}
			f.cp.Status.Addons.Version = "v1.36.6"
			f.cp.Status.Nodes = lodiav1alpha1.NodesStatus{}
		}), lodiav1alpha1.ReasonMaintaining},
		{"the same preflight out of a slot", held(running(revisionA), func(f *facts) {
			f.cp.Status.Target.Version = "v1.36.6"
			for _, c := range []*lodiav1alpha1.ComponentStatus{&f.cp.Status.Components.APIServer.ComponentStatus, &f.cp.Status.Components.ControllerManager, &f.cp.Status.Components.Scheduler} {
				c.Version = "v1.36.6"
			}
			f.cp.Status.Addons.Version = "v1.36.6"
			f.cp.Status.Nodes = lodiav1alpha1.NodesStatus{}
		}), lodiav1alpha1.ReasonWaitingForNodes},
		{"Maintaining before LatestGenerationNotObserved", held(inSlot, grantedB, condition(metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, ObservedGeneration: 2})), lodiav1alpha1.ReasonMaintaining},
		{"RollingOut before WaitingForWindow", held(closedWindow, func(f *facts) { *f.cp.Status.Components.Scheduler.UpdatedReplicas = 0 }), lodiav1alpha1.ReasonRollingOut},
		{"LatestGenerationNotObserved before Ready's reason", held(inWindow("12:00", "13:00", ""), condition(metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding, ObservedGeneration: 2})), lodiav1alpha1.ReasonLatestGenerationNotObserved},
		{"WaitingForWindow before Idle", held(closedWindow), lodiav1alpha1.ReasonWaitingForWindow},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := meta.FindStatusCondition(decide(c.f).status.Conditions, lodiav1alpha1.ConditionProgressing)
			if got == nil || got.Reason != c.want {
				t.Errorf("Progressing is %+v, want %s", got, c.want)
			}
		})
	}
}

var gatewayMode = func(f *facts) {
	f.cp.Spec.Endpoint.Gateway = lodiav1alpha1.GatewayEndpoint{ParentRef: lodiav1alpha1.ParentReference{Name: "tenants", Namespace: "gateway", SectionName: "tls"}}
	set(f, metav1.Condition{Type: lodiav1alpha1.ConditionRoutesReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonAccepted, ObservedGeneration: 3})
}

var loadBalancerMode = func(f *facts) {
	f.cp.Spec.Endpoint.LoadBalancer = &lodiav1alpha1.LoadBalancerEndpoint{}
	set(f, metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 3})
}

type refusalOn struct {
	name    string
	refusal metav1.Condition
	mode    func(*facts)
}

func (r refusalOn) reported(f *facts) {
	if r.mode != nil {
		r.mode(f)
	}
	condition(r.refusal)(f)
}

func refusedBeforeHold(conditionType, message string) metav1.Condition {
	return metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefusedBeforeHold, Message: message}
}

const untried = `cannot be tried: admission webhook "probe.lodia.io" does not support dry run`

var untriedUnderTheHold = []refusalOn{
	{"APIServerReady", refusedBeforeHold(lodiav1alpha1.ConditionAPIServerReady, "every replica is ready; the next write of ConfigMap dev-egress-selector "+untried), nil},
	{"LoadBalancerReady", refusedBeforeHold(lodiav1alpha1.ConditionLoadBalancerReady, "the load balancer reports 203.0.113.10; the next write of Service dev-apiserver "+untried), loadBalancerMode},
	{"RoutesReady", refusedBeforeHold(lodiav1alpha1.ConditionRoutesReady, "every route is Accepted; the next write of TLSRoute dev-apiserver "+untried), gatewayMode},
	{"DatastoreReady", refusedBeforeHold(lodiav1alpha1.ConditionDatastoreReady, "Etcd dev-etcd has quorum; the next write of NetworkPolicy dev-etcd "+untried), nil},
}

var retriedUnderTheHold = []refusalOn{
	{"APIServerReady True Refused", metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every replica is ready; the API server refuses NetworkPolicy dev-kube-scheduler"}, nil},
	{"APIServerReady True ObjectsControlledElsewhere", metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, Message: "every replica is ready; ConfigMap dev-egress is controlled by Deployment someone"}, nil},
	{"APIServerReady True AuthenticationInvalid", metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonAuthenticationInvalid, Message: "every replica is ready; the authentication configuration is not written"}, nil},
	{"APIServerReady, a refusal met beside one no dry run can try", metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every replica is ready; the API server refuses NetworkPolicy dev-kube-scheduler; the next write of ConfigMap dev-egress-selector " + untried}, nil},
	{"APIServerReady, a refusal of the dry run", metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every replica is ready; a dry run shows that the API server would refuse the next write of ConfigMap dev-egress-selector: injected"}, nil},
	{"APIServerReady False", metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the API server refuses Deployment dev-kube-scheduler"}, nil},
	{"LoadBalancerReady True", metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "the load balancer reports 203.0.113.10; the API server refuses Service dev-apiserver"}, loadBalancerMode},
	{"LoadBalancerReady False", metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the API server refuses Service dev-apiserver"}, loadBalancerMode},
	{"RoutesReady", metav1.Condition{Type: lodiav1alpha1.ConditionRoutesReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every route is Accepted; the API server refuses TLSRoute dev-apiserver"}, gatewayMode},
	{"AddonsApplied True Refused", metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "ConfigMap kube-system/coredns is refused by the tenant's API server"}, nil},
	{"AddonsApplied True ObjectsControlledElsewhere", metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, Message: "ConfigMap kube-system/x exists and is not Lodia's"}, nil},
	{"DatastoreReady", metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "Etcd dev-etcd has quorum; the API server refuses Etcd dev-etcd on certificate generation 2, the rest of its spec as stored"}, nil},
	{"AccessReady", metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "the bindings are bound; ClusterRoleBinding lodia:operator is refused"}, nil},
}

func TestARefusalNoDryRunCanTryIsGrantedInTheWindowAndASlot(t *testing.T) {
	nextStart := time.Date(2026, 11, 9, 13, 0, 0, 0, time.UTC)
	nowSecond := now.Rfc3339Copy().Time
	for _, r := range untriedUnderTheHold {
		failed := "the change Lodia started failed: " + quoted(&r.refusal)
		for _, c := range []struct {
			name string
			f    facts
			want granted
		}{
			{"a closed window", held(closedWindow, r.reported),
				granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&r.refusal), scheduleTime: &nextStart, requeue: 30 * time.Minute}},
			{"a closed window, an endpoint that moved", held(closedWindow, endpoints("203.0.113.10", "203.0.113.20"), r.reported),
				granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&r.refusal), scheduleTime: &nextStart, requeue: 30 * time.Minute}},
			{"a full fleet", held(fleet(holding("a", "a")), func(f *facts) { f.limit = 1 }, r.reported),
				granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&r.refusal), scheduleTime: &nowSecond, requeue: fleetRequeue}},
			{"an open window", held(inWindow("12:00", "13:00", ""), r.reported),
				granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true, takesSlot: true}},
			{"no window", held(r.reported),
				granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true, takesSlot: true}},
			{"a renderer behind both revisions", held(r.reported, carrying(lodiav1alpha1.SchedulerComponent, revisionC)),
				granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true, takesSlot: true}},
		} {
			t.Run(r.name+", "+c.name, func(t *testing.T) {
				expectGrant(t, c.f, c.want)
			})
		}
	}
}

func TestTheSlotOverARefusalNoDryRunCanTryGrantsEverythingPending(t *testing.T) {
	refusal := untriedUnderTheHold[0].refusal
	failed := "the change Lodia started failed: " + quoted(&refusal)
	d := expectGrant(t, held(inWindow("12:00", "13:00", ""), patches, onClass(4, 4, 5), condition(refusal)),
		granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true, takesSlot: true})
	expectVersion(t, d, versioned{version: latest137, step: lodiav1alpha1.UpgradeStepAPIServer, since: now.Rfc3339Copy().Time})
	expectClass(t, d, shared(5))
}

func TestARevisionGrantedAtOnceLeavesThePatchToTheRefusalThatItsWriterMeetsAgain(t *testing.T) {
	refusal := untriedUnderTheHold[0].refusal
	d := expectGrant(t, held(inWindow("12:00", "13:00", ""), patches, edited, condition(refusal)),
		granted{revision: revisionB, reason: lodiav1alpha1.ReasonFailed, message: quoted(&refusal)})
	expectVersion(t, d, versioned{version: "v1.37.1"})
}

func TestAfterTheGrantARefusalNoDryRunCouldTryFailsTheChangeOrEnds(t *testing.T) {
	refusal := untriedUnderTheHold[0].refusal
	failed := "the change Lodia started failed: " + quoted(&refusal)
	f := held(condition(refusal))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true, takesSlot: true}))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true}))
	f.now = present.Add(24 * time.Hour)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: failed, slot: true})

	met := metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every replica is ready; the API server refuses ConfigMap dev-egress-selector: injected"}
	condition(met)(&f)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: "the change Lodia started failed: " + quoted(&met), slot: true})

	condition(metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, Message: "every replica is ready"})(&f)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, message: "the change Lodia started rolls: not of operator revision " + revisionB + " yet: kube-apiserver, ", slot: true})
}

func TestARefusalItsWriterRetriesKeepsEverySlot(t *testing.T) {
	for _, r := range retriedUnderTheHold {
		for window, open := range map[string]func(*facts){"open": inWindow("12:00", "13:00", ""), "closed": closedWindow} {
			t.Run("held, "+r.name+", the window "+window, func(t *testing.T) {
				expectGrant(t, held(open, r.reported), granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&r.refusal)})
			})
			t.Run("held, an endpoint that moved, "+r.name+", the window "+window, func(t *testing.T) {
				expectGrant(t, held(open, endpoints("203.0.113.10", "203.0.113.20"), r.reported), granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&r.refusal)})
			})
		}
	}
	for _, r := range untriedUnderTheHold {
		t.Run("at rest, "+r.name, func(t *testing.T) {
			d := expectGrant(t, held(running(revisionA), inWindow("12:00", "13:00", ""), patches, r.reported), granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&r.refusal)})
			expectVersion(t, d, versioned{version: "v1.37.1"})
		})
	}
}

func TestProgressingNamesARefusalThatBlocksBeforeOneThatNoDryRunCanTry(t *testing.T) {
	blocking := metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "ConfigMap kube-system/coredns is refused by the tenant's API server"}
	first := untriedUnderTheHold[0].refusal
	for window, open := range map[string]func(*facts){"open": inWindow("12:00", "13:00", ""), "closed": closedWindow} {
		t.Run("the window "+window, func(t *testing.T) {
			expectGrant(t, held(open, condition(first), condition(blocking)), granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: quoted(&blocking)})
		})
	}
}

func TestAddonsNeverAppliedInFullSayNothingOfAnOperatorRevision(t *testing.T) {
	progressing := func(addons *lodiav1alpha1.AddonsStatus) string {
		t.Helper()
		c := meta.FindStatusCondition(decide(held(running(revisionA), func(f *facts) { f.cp.Status.Addons = addons })).status.Conditions, lodiav1alpha1.ConditionProgressing)
		if c == nil {
			t.Fatal("the decision has no Progressing")
		}
		return c.Reason + ": " + c.Message
	}
	none, stamped := progressing(nil), progressing(&lodiav1alpha1.AddonsStatus{ClientTrustReductionTime: &metav1.Time{Time: present}})
	if stamped != none || !strings.Contains(none, "the addons (no version)") {
		t.Errorf("Progressing says %q once status.addons has a loss of client trust alone, want what it says without one, %q", stamped, none)
	}
}

func TestAnOwnersRevisionThatIsRefusedFails(t *testing.T) {
	refused := condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the tenant refuses"})
	expectGrant(t, held(running(revisionA), refused, carrying(lodiav1alpha1.APIServerComponent, revisionC)),
		granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"})
	expectGrant(t, held(running(revisionA), refused),
		granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed, message: "the tenant refuses"})
}

func TestAnotherOwnersObjectInTheTenantFailsTheChangeInItsSlot(t *testing.T) {
	const message = "the change Lodia started failed: AddonsApplied: ObjectsControlledElsewhere: ConfigMap kube-system/x exists and is not Lodia's"
	f := held(slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }, reportsAll(revisionB),
		func(f *facts) { f.cp.Status.Addons.OperatorRevision = revisionA },
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, Message: "ConfigMap kube-system/x exists and is not Lodia's; delete it or disable the addon"}),
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(present.Add(-time.Hour))}))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: message}))
	f.now = present.Add(24 * time.Hour)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: message})
	f.revision = revisionC
	expectGrant(t, f, granted{revision: revisionC, reason: lodiav1alpha1.ReasonMaintenanceFailed, slot: true, message: message})
}

func TestAnUnrenderableReleaseBetweenKeepsTheSlotOfAFailedTenant(t *testing.T) {
	const revisionD = "v1.3.0+dddd"
	f := held(slotted(lodiav1alpha1.ReasonMaintenanceFailed, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }, reportsAll(revisionB), settlingAt(present.Add(-time.Hour)), closedWindow, running(revisionC),
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused"}),
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(present.Add(-time.Hour))}),
		func(f *facts) { f.cp.Status.Components.Scheduler.Version = "v1.34.9" })
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonUnsupported, message: "and status.components.scheduler.version v1.34.9 is none of them", slot: true}))
	f.cp.Status.Components.Scheduler.Version = "v1.37.1"
	f.revision = revisionD
	expectGrant(t, f, granted{revision: revisionD, reason: lodiav1alpha1.ReasonMaintaining, message: "the change Lodia started rolls", slot: true})
}

func TestASlotSurvivesTimeZoneUnsupported(t *testing.T) {
	f := held(slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }, inWindow("12:00", "13:00", "Mars/Olympus_Mons"))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonTimeZoneUnsupported, slot: true}))
	reportsAll(revisionB)(&f)
	condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused"})(&f)
	rolledOut := present.Add(time.Hour)
	f.now = rolledOut
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonTimeZoneUnsupported, settlingStartTime: &rolledOut, requeue: settling, slot: true}))
	condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(rolledOut)})(&f)
	f.now = rolledOut.Add(settling)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: "Ready is not True 45s after the change Lodia started rolled out", settlingStartTime: &rolledOut, slot: true})
}

func TestAPausedPassKeepsTheSlotAndADeletingPassFreesIt(t *testing.T) {
	tenSecondsAgo := metav1.NewTime(present.Add(-10 * time.Second))
	for _, c := range []struct {
		name   string
		change func(*facts)
		want   *lodiav1alpha1.MaintenanceStatus
	}{
		{"paused, an edit", func(f *facts) { f.cp.Spec.Paused, f.cp.Generation = new(true), 4 },
			&lodiav1alpha1.MaintenanceStatus{LastHandled: "t1", SettlingStartTime: &tenSecondsAgo, SlotAcquireTime: &metav1.Time{Time: slotTaken}}},
		{"deleting", func(f *facts) { f.cp.DeletionTimestamp = &started },
			&lodiav1alpha1.MaintenanceStatus{LastHandled: "t1"}},
		{"paused and deleting", func(f *facts) { f.cp.Spec.Paused, f.cp.DeletionTimestamp = new(true), &started },
			&lodiav1alpha1.MaintenanceStatus{LastHandled: "t1"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := decide(held(slotted(lodiav1alpha1.ReasonMaintaining, 3), settlingAt(tenSecondsAgo.Time), handled("t1"), scheduled(present.Add(-time.Minute)), c.change))
			if !equality.Semantic.DeepEqual(d.status.Maintenance, c.want) {
				t.Errorf("maintenance is %+v, want %+v", d.status.Maintenance, c.want)
			}
			if target := d.status.Target; target == nil || target.OperatorRevision != revisionA || target.ScheduleTime != nil {
				t.Errorf("target is %+v, want the stored revision %s and no scheduleTime", target, revisionA)
			}
		})
	}
}

func tenantIn(namespace string, change ...func(*facts)) facts {
	f := held(append([]func(*facts){func(f *facts) { f.limit = 1 }}, change...)...)
	f.cp.Namespace = namespace
	return f
}

func among(f *facts, others ...facts) {
	var cps []lodiav1alpha1.ControlPlane
	for _, o := range others {
		cps = append(cps, *o.cp)
	}
	f.fleet = fleetOf(cps, f.cp, f.now)
}

func when(t time.Time) func(*facts) { return func(f *facts) { f.now = t } }

func TestAWaitForASlotUnderAnEarlierReasonIsQueued(t *testing.T) {
	nowSecond := now.Rfc3339Copy().Time
	tenMinutesOn := present.Add(10 * time.Minute)
	for _, c := range []struct {
		name, reason string
		change       func(*facts)
	}{
		{"what rolls", lodiav1alpha1.ReasonRollingOut, etcdRolls},
		{"a condition behind the generation", lodiav1alpha1.ReasonLatestGenerationNotObserved, func(f *facts) {
			f.cp.Generation = 4
			for i := range f.cp.Status.Conditions {
				f.cp.Status.Conditions[i].ObservedGeneration = 3
			}
			meta.FindStatusCondition(f.cp.Status.Conditions, lodiav1alpha1.ConditionProgressing).ObservedGeneration = 4
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := tenantIn("x", slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB })
			waits := tenantIn("a", c.change)
			among(&waits, x)
			adopt(waits.cp, expectGrant(t, waits, granted{revision: revisionA, reason: c.reason, scheduleTime: &nowSecond, requeue: fleetRequeue}))

			x.cp.Status.Maintenance = nil
			later := tenantIn("b", when(tenMinutesOn))
			among(&later, x, waits)
			adopt(later.cp, expectGrant(t, later, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &tenMinutesOn, requeue: fleetRequeue}))

			waits = tenantIn("a", when(tenMinutesOn), func(f *facts) { f.cp.Status = waits.cp.Status })
			among(&waits, x, later)
			expectGrant(t, waits, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true})
		})
	}
}

func TestASharedWindowStartGoesByTheQueue(t *testing.T) {
	opens := func(f *facts) {
		f.cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: "12:30", End: "13:30"}}
		f.cp.Status.Target.ScheduleTime = &metav1.Time{Time: present}
		set(f, metav1.Condition{Type: lodiav1alpha1.ConditionProgressing, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForWindow, ObservedGeneration: 3})
	}
	for _, first := range []string{"a", "z"} {
		t.Run(first+" passes first", func(t *testing.T) {
			tenants := map[string]facts{"a": tenantIn("a", opens), "z": tenantIn("z", opens)}
			other := map[string]string{"a": "z", "z": "a"}
			for _, ns := range []string{first, other[first]} {
				f := tenants[ns]
				among(&f, tenants[other[ns]])
				want := granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true}
				if ns == "z" {
					want = granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &present, requeue: fleetRequeue}
				}
				adopt(f.cp, expectGrant(t, f, want))
			}
		})
	}
}

func TestATenantNotReadyLeavesTheQueue(t *testing.T) {
	unreachable := condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused"})
	reachable := condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionTrue, Reason: "Fine"})
	t.Run("counted at its window's start until its own pass there finds it not Ready", func(t *testing.T) {
		a := tenantIn("a", unreachable, func(f *facts) {
			f.cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: "12:30", End: "13:30"}}
			f.cp.Status.Target.ScheduleTime = &metav1.Time{Time: present}
		})
		z := tenantIn("z")
		among(&z, a)
		adopt(z.cp, expectGrant(t, z, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &present, requeue: fleetRequeue}))
		among(&a, z)
		adopt(a.cp, expectGrant(t, a, granted{revision: revisionA, reason: lodiav1alpha1.ReasonExternalProbeFailed, message: "Reachable: api: refused"}))
		when(present.Add(fleetRequeue))(&z)
		among(&z, a)
		expectGrant(t, z, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true})
	})
	t.Run("and comes back behind those queued meanwhile", func(t *testing.T) {
		x := tenantIn("x", slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB })
		first, second, third := present.Add(-30*time.Minute), present.Add(-20*time.Minute), present.Add(-10*time.Minute)
		a := tenantIn("a", scheduled(first), progressingAs(lodiav1alpha1.ReasonFleetLimit, 3), unreachable, when(second))
		among(&a, x)
		adopt(a.cp, expectGrant(t, a, granted{revision: revisionA, reason: lodiav1alpha1.ReasonExternalProbeFailed, message: "Reachable: api: refused"}))
		b := tenantIn("b", when(second))
		among(&b, x, a)
		adopt(b.cp, expectGrant(t, b, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &second, requeue: fleetRequeue}))
		reachable(&a)
		when(third)(&a)
		among(&a, x, b)
		adopt(a.cp, expectGrant(t, a, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &third, requeue: fleetRequeue}))

		x.cp.Status.Maintenance = nil
		when(present)(&a)
		among(&a, x, b)
		adopt(a.cp, expectGrant(t, a, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &third, requeue: fleetRequeue}))
		when(present)(&b)
		among(&b, x, a)
		expectGrant(t, b, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true})
	})
}

func TestADeadlineThatStandsBeforeTheGrantKeepsItWaiting(t *testing.T) {
	pastDeadline := condition(metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, Message: "kube-apiserver: ReplicaSet has timed out progressing"})
	f := held(inWindow("12:00", "13:00", ""), pastDeadline, scheduled(present.Add(-time.Minute)))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionA, reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, message: "operator revision " + revisionB + " waits until no rollout is past its deadline: APIServerReady: kube-apiserver: ReplicaSet has timed out progressing"}))
	condition(metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: "Fine"})(&f)
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true}))
	pastDeadline(&f)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: "the change Lodia started failed: APIServerReady: ProgressDeadlineExceeded: kube-apiserver: ReplicaSet has timed out progressing", slot: true})
}

func TestATenantWaitingAfterTheGrantKeepsTheSlotMaintaining(t *testing.T) {
	f := held(inWindow("12:00", "13:00", ""),
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForAccess, Message: "Secret dev-ca-bundle is not controlled by this ControlPlane"}),
		condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForAccess, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(present.Add(-time.Hour))}))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true}))
	reportsAll(revisionB)(&f)
	f.cp.Status.Addons.OperatorRevision = revisionA
	for _, after := range []time.Duration{time.Hour, 24 * time.Hour} {
		f.now = present.Add(after)
		adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, message: "not of operator revision " + revisionB + " yet: the addons", slot: true}))
	}

	ends := f
	ends.cp = f.cp.DeepCopy()
	condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonApplied})(&ends)
	reportsAll(revisionB)(&ends)
	expectGrant(t, ends, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, settlingStartTime: new(f.now), requeue: settling, slot: true})

	edited := f
	edited.cp = f.cp.DeepCopy()
	edited.cp.Generation = 4
	expectGrant(t, edited, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, message: "not of operator revision " + revisionB + " yet: the addons", slot: true})
}

func TestATokenRemovedAndSetAgainIsNotHandledTwice(t *testing.T) {
	nextStart := time.Date(2026, 11, 9, 13, 0, 0, 0, time.UTC)
	f := held(closedWindow, requested("t1"), handled("t0"))
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, lastHandled: "t1"}))
	reportsAll(revisionB)(&f)
	f.cp.Annotations = nil
	f.revision = revisionC
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonWaitingForWindow, lastHandled: "t1", scheduleTime: &nextStart, requeue: 30 * time.Minute}))
	requested("t1")(&f)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonWaitingForWindow, lastHandled: "t1", scheduleTime: &nextStart, requeue: 30 * time.Minute})
}

func TestRuleTwoKeepsTheSlotSettling(t *testing.T) {
	tenSecondsAgo := present.Add(-10 * time.Second)
	outside := func(f *facts) {
		f.cp.Spec.Version, f.cp.Status.Target.Version, f.cp.Status.Target.OperatorRevision = "v1.34.9", "v1.34.9", revisionB
		for _, c := range []*lodiav1alpha1.ComponentStatus{&f.cp.Status.Components.APIServer.ComponentStatus, &f.cp.Status.Components.ControllerManager, &f.cp.Status.Components.Scheduler} {
			c.Version = "v1.34.9"
		}
		f.cp.Status.Addons.Version = "v1.34.9"
	}
	f := held(slotted(lodiav1alpha1.ReasonMaintaining, 3), outside, reportsAll(revisionB), running(revisionC), settlingAt(tenSecondsAgo))
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonUnsupported, settlingStartTime: &tenSecondsAgo, requeue: settling - 10*time.Second, slot: true})
	f.now = present.Add(settling)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonUnsupported})
}

func TestAnOwnersEditOrAPauseOfAFailedTenantKeepsTheNextReleaseReachingIt(t *testing.T) {
	hourAgo := present.Add(-time.Hour)
	failedByB := func(t *testing.T) facts {
		f := held(slotted(lodiav1alpha1.ReasonMaintenanceFailed, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB }, reportsAll(revisionB), settlingAt(hourAgo),
			condition(metav1.Condition{Type: lodiav1alpha1.ConditionReachable, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, Message: "api: refused"}),
			condition(metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonExternalProbeFailed, ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(hourAgo)}))
		adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, settlingStartTime: &hourAgo, slot: true}))
		return f
	}
	stillFailed := granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: "Ready is not True 45s after the change Lodia started rolled out", settlingStartTime: &hourAgo, slot: true}
	paused := granted{revision: revisionB, reason: lodiav1alpha1.ReasonPaused, settlingStartTime: &hourAgo, slot: true}
	fixed := granted{revision: revisionC, reason: lodiav1alpha1.ReasonMaintaining, message: "the change Lodia started rolls: not of operator revision " + revisionC + " yet: kube-apiserver, ", slot: true}
	t.Run("an owner's edit while release B runs", func(t *testing.T) {
		f := failedByB(t)
		f.cp.Generation = 4
		adopt(f.cp, expectGrant(t, f, stillFailed))
		for i := range f.cp.Status.Conditions {
			f.cp.Status.Conditions[i].ObservedGeneration = 4
		}
		adopt(f.cp, expectGrant(t, f, stillFailed))
		f.revision = revisionC
		adopt(f.cp, expectGrant(t, f, fixed))
		f.now = present.Add(24 * time.Hour)
		expectGrant(t, f, fixed)
	})
	t.Run("a pause and an unpause while release B runs", func(t *testing.T) {
		f := failedByB(t)
		f.cp.Spec.Paused, f.cp.Generation = new(true), 4
		adopt(f.cp, expectGrant(t, f, paused))
		f.cp.Spec.Paused, f.cp.Generation = new(false), 5
		adopt(f.cp, expectGrant(t, f, stillFailed))
		f.revision = revisionC
		expectGrant(t, f, fixed)
	})
	t.Run("release C while paused, granted at the unpause", func(t *testing.T) {
		f := failedByB(t)
		f.cp.Spec.Paused, f.cp.Generation = new(true), 4
		f.revision = revisionC
		adopt(f.cp, expectGrant(t, f, paused))
		f.cp.Spec.Paused, f.cp.Generation = new(false), 5
		expectGrant(t, f, fixed)
	})
}

func TestAnOwnersEditOfATenantInASlotRollsInItAndSettlesIt(t *testing.T) {
	f := held(slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB })
	f.cp.Generation = 4
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, message: "not of operator revision " + revisionB + " yet: kube-apiserver, kube-controller-manager, kube-scheduler, the addons, etcd", slot: true}))
	for i := range f.cp.Status.Conditions {
		f.cp.Status.Conditions[i].ObservedGeneration = 4
	}
	reportsAll(revisionB)(&f)
	*f.cp.Status.Components.APIServer.UpdatedReplicas = 0
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, message: "kube-apiserver: 0 of 1 replicas updated", slot: true}))

	refused := f
	refused.cp = f.cp.DeepCopy()
	condition(metav1.Condition{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the tenant refuses the edit", ObservedGeneration: 4})(&refused)
	expectGrant(t, refused, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintenanceFailed, message: "the change Lodia started failed: AddonsApplied: Refused: the tenant refuses the edit", slot: true})

	*f.cp.Status.Components.APIServer.UpdatedReplicas = 1
	adopt(f.cp, expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, settlingStartTime: new(now.Rfc3339Copy().Time), requeue: settling, slot: true}))
	f.now = present.Add(settling)
	expectGrant(t, f, granted{revision: revisionB, reason: lodiav1alpha1.ReasonIdle})
}

func TestAPausedTenantInASlotCountsSoUnpausingStaysWithinTheLimit(t *testing.T) {
	nowSecond := now.Rfc3339Copy().Time
	x := tenantIn("x", slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB })
	x.cp.Spec.Paused, x.cp.Generation = new(true), 4
	adopt(x.cp, expectGrant(t, x, granted{revision: revisionB, reason: lodiav1alpha1.ReasonPaused, slot: true}))
	y := tenantIn("y")
	among(&y, x)
	adopt(y.cp, expectGrant(t, y, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &nowSecond, requeue: fleetRequeue}))

	x.cp.Spec.Paused, x.cp.Generation = new(false), 5
	among(&x, y)
	adopt(x.cp, expectGrant(t, x, granted{revision: revisionB, reason: lodiav1alpha1.ReasonMaintaining, slot: true}))
	among(&y, x)
	expectGrant(t, y, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &nowSecond, requeue: fleetRequeue})
}

func TestEveryPathThatDoesNotWaitRemovesScheduleTime(t *testing.T) {
	pastDeadline := condition(metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonProgressDeadlineExceeded, Message: "past the deadline"})
	for _, c := range []struct {
		name   string
		change func(*facts)
		want   granted
	}{
		{"nothing pending: the running revision is the granted one", running(revisionA),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonIdle}},
		{"rule 2: the running revision cannot render a report", func(f *facts) { f.cp.Status.Addons.Version = "v1.34.9" },
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonUnsupported}},
		{"rule 3: a token", requested("t1"),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut, lastHandled: "t1"}},
		{"rule 4: Failed", func(f *facts) {
			pastDeadline(f)
			carrying(lodiav1alpha1.SchedulerComponent, revisionC)(f)
		}, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFailed}},
		{"rule 5: an endpoint that moved", endpoints("203.0.113.10", "203.0.113.20"),
			granted{revision: revisionB, reason: lodiav1alpha1.ReasonRollingOut}},
		{"rule 6: TimeZoneUnsupported", inWindow("12:00", "13:00", "Mars/Olympus_Mons"),
			granted{revision: revisionA, reason: lodiav1alpha1.ReasonTimeZoneUnsupported}},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := tenantIn("x", scheduled(present.Add(-time.Hour)), progressingAs(lodiav1alpha1.ReasonFleetLimit, 3), c.change)
			adopt(x.cp, expectGrant(t, x, c.want))
			y := tenantIn("y")
			if x.revision == revisionA {
				y = tenantIn("y", running(revisionA), grantedB, reportsAll(revisionB), ranAt(revisionB))
			}
			among(&y, x)
			expectGrant(t, y, granted{revision: y.revision, reason: lodiav1alpha1.ReasonMaintaining, takesSlot: true, slot: true})
		})
	}
}

func TestATenantOfTheSameNamespaceCounts(t *testing.T) {
	nowSecond := now.Rfc3339Copy().Time
	named := func(name string) func(*facts) { return func(f *facts) { f.cp.Name = name } }
	for _, c := range []struct {
		name  string
		other facts
	}{
		{"in the only slot", tenantIn("team", named("dev"), slotted(lodiav1alpha1.ReasonMaintaining, 3), func(f *facts) { f.cp.Status.Target.OperatorRevision = revisionB })},
		{"queued before it", tenantIn("team", named("qa"), scheduled(present.Add(-time.Hour)), progressingAs(lodiav1alpha1.ReasonFleetLimit, 3))},
	} {
		t.Run(c.name, func(t *testing.T) {
			prod := tenantIn("team", named("prod"))
			among(&prod, c.other)
			expectGrant(t, prod, granted{revision: revisionA, reason: lodiav1alpha1.ReasonFleetLimit, scheduleTime: &nowSecond, requeue: fleetRequeue})
		})
	}
}
