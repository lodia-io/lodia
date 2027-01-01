// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"fmt"
	"slices"
	"strings"
)

func cases() []testCase {
	return slices.Concat(
		operatorDown(), controlPlaneNotReady(), controlPlaneDeletionStuck(), redundancyLost(), rolloutStuck(),
		certificateExpiring(), rotationStalled(), rotationCutsNodesOff(), backupNotReady(), etcdSpaceNearQuota(), etcdNoLeader(),
		memberRestore("LodiaEtcdMemberRestored", "Snapshots", "LodiaEtcdMemberStartedEmpty", "Empty"),
		memberRestore("LodiaEtcdMemberStartedEmpty", "Empty", "LodiaEtcdMemberRestored", "Snapshots"),
		controllerManagerHeld(), controllerManagerHoldBlocked(), upgradeFailed(), upgradeStalled(),
		maintenanceHalted(), maintenanceSlotHeldLong(), reconcileErrors(), cacheBehind(), healthSamplingLate(), kubernetesEndOfSupport(),
	)
}

func operatorDown() []testCase {
	const alert = "LodiaOperatorDown"
	leader := func(p pod, values string) batch {
		return operator("leader_election_master_status", values, "name", "lodia.io").on(p)
	}
	return []testCase{
		{
			name:   alert + " fires on a standby's 0 alone",
			series: leader(podB, "0x20"),
			checks: []check{{270, alert, nil}, {300, alert, []alertLabels{{}}}},
		},
		{
			name:   alert + " fires with no series at all",
			series: operator("lodia_fleet_max_concurrent_rollouts", "5x20"),
			checks: []check{{270, alert, nil}, {300, alert, []alertLabels{{}}}},
		},
		{
			name:   alert + " stays silent while the first replica leads",
			series: join(leader(podA, "1x20"), leader(podB, "0x20")),
			checks: []check{{300, alert, nil}, {600, alert, nil}},
		},
		{
			name:   alert + " stays silent while the second replica leads",
			series: join(leader(podA, "0x20"), leader(podB, "1x20")),
			checks: []check{{300, alert, nil}, {600, alert, nil}},
		},
		{
			name:   alert + " stays silent through 210 seconds without a leader between two",
			series: join(leader(podA, "1x10 stale"), leader(podB, "0x17 1x20")),
			checks: []check{{330, alert, nil}, {510, alert, nil}, {540, alert, nil}, {900, alert, nil}},
		},
		{
			name:   alert + " keeps firing for 4 minutes after a leader returns",
			series: leader(podA, "_x20 1x20"),
			checks: []check{
				{300, alert, []alertLabels{{}}}, {600, alert, []alertLabels{{}}}, {810, alert, []alertLabels{{}}},
				{840, alert, nil},
			},
		},
	}
}

func controlPlaneNotReady() []testCase {
	const alert = "LodiaControlPlaneNotReady"
	ready0 := func(cp string) batch { return cond(cp, "Ready", "True", "0x40") }
	readySince := func(cp string, at int) batch {
		return tenant(transitionMetric, cp, fmt.Sprintf("%dx40", at), "type", "Ready")
	}
	return []testCase{
		{
			name: alert + " on each side of its exclusions",
			series: join(
				ready0("unknown"), reason("unknown", "Ready", "Reconciling", "1x40"),
				ready0("conflict"), reason("conflict", "Ready", "HostnameConflict", "1x40"),
				reason("conflict", "ControllersLeading", "Leading", "1x40"),
				ready0("held-ca"), reason("held-ca", "Ready", "KeyMissing", "1x40"),
				reason("held-ca", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("held"), reason("held", "Ready", "AwaitingRelease", "1x40"),
				reason("held", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("source"), reason("source", "Ready", "SourceExists", "1x40"),
				reason("source", "ControllersLeading", "SourceExists", "1x40"),
				ready0("held-conflict"), reason("held-conflict", "Ready", "HostnameConflict", "1x40"),
				reason("held-conflict", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("source-conflict"), reason("source-conflict", "Ready", "HostnameConflict", "1x40"),
				reason("source-conflict", "ControllersLeading", "SourceExists", "1x40"),
				ready0("balancer-waiting"), reason("balancer-waiting", "Ready", "WaitingForLoadBalancer", "1x40"),
				reason("balancer-waiting", "ControllersLeading", "Leading", "1x40"),
				ready0("held-balancer-waiting"), reason("held-balancer-waiting", "Ready", "WaitingForLoadBalancer", "1x40"),
				reason("held-balancer-waiting", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("source-balancer-waiting"), reason("source-balancer-waiting", "Ready", "WaitingForLoadBalancer", "1x40"),
				reason("source-balancer-waiting", "ControllersLeading", "SourceExists", "1x40"),
				ready0("mismatch"), reason("mismatch", "Ready", "AddressMismatch", "1x40"),
				reason("mismatch", "ControllersLeading", "Leading", "1x40"),
				ready0("held-mismatch"), reason("held-mismatch", "Ready", "AddressMismatch", "1x40"),
				reason("held-mismatch", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("source-mismatch"), reason("source-mismatch", "Ready", "AddressMismatch", "1x40"),
				reason("source-mismatch", "ControllersLeading", "SourceExists", "1x40"),
				ready0("unreachable"), reason("unreachable", "Ready", "ExternalProbeFailed", "1x40"),
				reason("unreachable", "ControllersLeading", "Leading", "1x40"),
				ready0("held-unreachable"), reason("held-unreachable", "Ready", "ExternalProbeFailed", "1x40"),
				reason("held-unreachable", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("source-unreachable"), reason("source-unreachable", "Ready", "ExternalProbeFailed", "1x40"),
				reason("source-unreachable", "ControllersLeading", "SourceExists", "1x40"),
				ready0("held-unavailable"), reason("held-unavailable", "Ready", "Unavailable", "1x40"),
				reason("held-unavailable", "ControllersLeading", "AwaitingRelease", "1x40"),
				ready0("deleting"), reason("deleting", "Ready", "Deleting", "1x40"),
				ready0("restore-backup"), reason("restore-backup", "Ready", "WaitingForBackup", "1x40"), readySince("restore-backup", 0),
				ready0("restore-conflict"), reason("restore-conflict", "Ready", "HostnameConflict", "1x40"), readySince("restore-conflict", 0),
				reason("restore-conflict", "ControllersLeading", "WaitingForAccess", "1x40"),
				reason("restore-conflict", "DatastoreReady", "Restoring", "1x40"),
				ready0("paused"), reason("paused", "Ready", "Unavailable", "1x40"), reason("paused", "Progressing", "Paused", "1x40"),
				cond("ready", "Ready", "True", "1x40"), reason("ready", "Ready", "Ready", "1x40"),
				join(
					ready0("unknown"), reason("unknown", "Ready", "Deleting", "1x40"), reason("unknown", "Progressing", "Paused", "1x40"),
					ready0("conflict"), reason("conflict", "Ready", "HostnameConflict", "1x40"),
					reason("conflict", "ControllersLeading", "AwaitingRelease", "1x40"),
					ready0("mismatch"), reason("mismatch", "Ready", "AddressMismatch", "1x40"),
					reason("mismatch", "ControllersLeading", "SourceExists", "1x40"),
				).in("tenants-b"),
			),
			checks: []check{
				{570, alert, nil},
				{600, alert, []alertLabels{
					tenantAlert("unknown"), tenantAlert("conflict"), tenantAlert("held-ca"),
					tenantAlert("balancer-waiting"), tenantAlert("mismatch"), tenantAlert("unreachable"), tenantAlert("held-unavailable"),
					tenantAlert("restore-backup"), tenantAlert("restore-conflict"),
				}},
			},
		},
		{
			name: alert + " on each side of a restore's hour",
			series: join(
				ready0("stuck"), reason("stuck", "Ready", "Restoring", "1x40"), readySince("stuck", -3600),
				ready0("restoring"), reason("restoring", "Ready", "Restoring", "1x40"), readySince("restoring", 30-3600),
				join(ready0("stuck"), reason("stuck", "Ready", "Restoring", "1x40"), readySince("stuck", 0)).in("tenants-b"),
			),
			checks: []check{
				{570, alert, nil},
				{600, alert, []alertLabels{tenantAlert("stuck")}},
				{630, alert, []alertLabels{tenantAlert("stuck"), tenantAlert("restoring")}},
			},
		},
		{
			name: alert + " stays silent while a refusal stands on a tenant that serves",
			series: join(
				cond("authentication", "Ready", "True", "1x40"), reason("authentication", "Ready", "AuthenticationInvalid", "1x40"),
				cond("refused", "Ready", "True", "1x40"), reason("refused", "Ready", "Refused", "1x40"),
				cond("held-class", "Ready", "True", "1x40"), reason("held-class", "Ready", "SecretNotFound", "1x40"),
				cond("before-hold", "Ready", "True", "1x40"), reason("before-hold", "Ready", "RefusedBeforeHold", "1x40"),
				cond("first", "Ready", "True", "0x40"), reason("first", "Ready", "Refused", "1x40"),
			),
			checks: []check{{600, alert, []alertLabels{tenantAlert("first")}}},
		},
		failover(alert, tenantAlert("a"), 900, cond("a", "Ready", "True", "0")),
		{
			name: alert + " starts its for again after a failover drops it pending",
			series: join(
				cond("a", "Ready", "True", "0x10 stale"),
				cond("a", "Ready", "True", "_x18 0x40").on(podB),
			),
			checks: []check{{600, alert, nil}, {1110, alert, nil}, {1140, alert, []alertLabels{tenantAlert("a")}}},
			asIs:   true,
		},
	}
}

func controlPlaneDeletionStuck() []testCase {
	const alert = "LodiaControlPlaneDeletionStuck"
	return []testCase{
		{
			name: alert + " at its for, and never while paused",
			series: join(
				reason("deleting", "Ready", "Deleting", "1x70"), reason("deleting", "Progressing", "Deleting", "1x70"),
				reason("paused", "Ready", "Deleting", "1x70"), reason("paused", "Progressing", "Paused", "1x70"),
				reason("ready", "Ready", "Ready", "1x70"),
				join(reason("deleting", "Ready", "Deleting", "1x70"), reason("deleting", "Progressing", "Paused", "1x70")).in("tenants-b"),
			),
			checks: []check{{1770, alert, nil}, {1800, alert, []alertLabels{tenantAlert("deleting")}}},
		},
		{
			name: alert + " fires 30 minutes after a pause ends during the deletion",
			series: join(
				reason("unpaused", "Ready", "Deleting", "1x110"),
				reason("unpaused", "Progressing", "Paused", "1x40 stale"), reason("unpaused", "Progressing", "Deleting", "_x41 1x69"),
			),
			checks: []check{{3000, alert, nil}, {3030, alert, []alertLabels{tenantAlert("unpaused")}}},
			asIs:   true,
		},
		failover(alert, tenantAlert("a"), 1800, reason("a", "Ready", "Deleting", "1")),
	}
}

func redundancyLost() []testCase {
	const alert = "LodiaRedundancyLost"
	comp := func(cp, component string, total, ready int) batch {
		return join(
			tenant("lodia_controlplane_component_replicas", cp, fmt.Sprintf("%dx40", total), "component", component),
			tenant("lodia_controlplane_component_replicas_ready", cp, fmt.Sprintf("%dx40", ready), "component", component),
		)
	}
	mem := func(cp string, total, ready int) batch {
		return join(
			tenant("lodia_controlplane_datastore_replicas", cp, fmt.Sprintf("%dx40", total)),
			tenant("lodia_controlplane_datastore_replicas_ready", cp, fmt.Sprintf("%dx40", ready)),
		)
	}
	return []testCase{
		{
			name: alert + " on each side of its thresholds and exclusions",
			series: join(
				comp("api", "apiServer", 3, 2), mem("api", 3, 3),
				comp("etcd", "apiServer", 3, 3), mem("etcd", 3, 2),
				comp("single", "apiServer", 1, 0), mem("single", 1, 1),
				comp("quorum", "apiServer", 3, 3), mem("quorum", 3, 1),
				mem("pair", 2, 1),
				comp("held", "controllerManager", 0, 0), mem("held", 1, 1),
				comp("full", "apiServer", 3, 3), comp("full", "scheduler", 2, 2), mem("full", 3, 3),
				comp("paused", "apiServer", 3, 2), mem("paused", 3, 2), reason("paused", "Progressing", "Paused", "1x40"),
				comp("deleting", "apiServer", 3, 2), mem("deleting", 3, 2), reason("deleting", "Ready", "Deleting", "1x40"),
				join(
					comp("api", "apiServer", 3, 2), mem("api", 3, 3),
					reason("api", "Progressing", "Paused", "1x40"), reason("api", "Ready", "Deleting", "1x40"),
				).in("tenants-b"),
			),
			checks: []check{
				{870, alert, nil},
				{900, alert, []alertLabels{tenantAlert("api", "component", "apiServer"), tenantAlert("etcd")}},
			},
		},
		failover(alert, tenantAlert("a", "component", "apiServer"), 900,
			tenant("lodia_controlplane_component_replicas", "a", "3", "component", "apiServer"),
			tenant("lodia_controlplane_component_replicas_ready", "a", "2", "component", "apiServer"),
		),
	}
}

func rolloutStuck() []testCase {
	const alert = "LodiaRolloutStuck"
	threeMembers := func(cp string, ready int, updated ...int) batch {
		b := join(
			tenant("lodia_controlplane_datastore_replicas", cp, "3x130"),
			tenant("lodia_controlplane_datastore_replicas_ready", cp, fmt.Sprintf("%dx130", ready)),
		)
		for _, u := range updated {
			b = join(b, tenant("lodia_controlplane_datastore_replicas_updated", cp, fmt.Sprintf("%dx130", u)))
		}
		return b
	}
	return []testCase{
		{
			name: alert + " on each side of its thresholds and exclusions",
			series: join(
				threeMembers("etcd", 3, 2),
				threeMembers("unreported", 3),
				threeMembers("down", 2, 2),
				threeMembers("slot", 3, 2), tenant(slotMetric, "slot", "0x130"),
				threeMembers("upgrading", 3, 2), tenant(upgradeMetric, "upgrading", "0x130", "step", "APIServer"),
				threeMembers("paused", 3, 2), reason("paused", "Progressing", "Paused", "1x130"),
				threeMembers("deleting", 3, 2), reason("deleting", "Ready", "Deleting", "1x130"),
				join(
					threeMembers("unreported", 3, 3), tenant(slotMetric, "unreported", "0x130"),
					tenant(upgradeMetric, "unreported", "0x130", "step", "APIServer"),
					reason("unreported", "Progressing", "Paused", "1x130"), reason("unreported", "Ready", "Deleting", "1x130"),
				).in("tenants-b"),
			),
			checks: []check{
				{3570, alert, nil},
				{3600, alert, []alertLabels{tenantAlert("etcd"), tenantAlert("unreported")}},
			},
		},
		{
			name: alert + " on Progressing rolling an hour outside a slot",
			series: join(
				reason("rolling", "Progressing", "RollingOut", "1x130"),
				reason("lagging", "Progressing", "LatestGenerationNotObserved", "1x130"),
				reason("slot", "Progressing", "RollingOut", "1x130"), tenant(slotMetric, "slot", "0x130"),
				reason("upgrading", "Progressing", "LatestGenerationNotObserved", "1x130"), tenant(upgradeMetric, "upgrading", "0x130", "step", "APIServer"),
				reason("idle", "Progressing", "Idle", "1x130"),
				join(reason("rolling", "Progressing", "RollingOut", "1x130"), tenant(slotMetric, "rolling", "0x130")).in("tenants-b"),
			),
			checks: []check{
				{3570, alert, nil},
				{3600, alert, []alertLabels{tenantAlert("rolling"), tenantAlert("lagging")}},
			},
		},
		{
			name: alert + " through a switch of Progressing between its two rolling reasons",
			series: join(
				reason("switching", "Progressing", "RollingOut", "1x59 _x71"),
				reason("switching", "Progressing", "LatestGenerationNotObserved", "_x60 1x70"),
			),
			checks: []check{{3570, alert, nil}, {3600, alert, []alertLabels{tenantAlert("switching")}}},
			asIs:   true,
		},
		failover(alert, tenantAlert("a"), 3600,
			tenant("lodia_controlplane_datastore_replicas_ready", "a", "3"),
			tenant("lodia_controlplane_datastore_replicas_updated", "a", "2"),
		),
	}
}

func certificateExpiring() []testCase {
	const alert = "LodiaCertificateExpiring"
	const expiration = "lodia_controlplane_certificates_expiration_timestamp_seconds"
	const soon = 14*86400 + 3600
	return []testCase{
		{
			name: alert + " on each side of 14 days, also while paused or not Ready",
			series: join(
				tenant(expiration, "expiring", fmt.Sprintf("%dx250", soon)),
				tenant(expiration, "paused", fmt.Sprintf("%dx250", soon)), reason("paused", "Progressing", "Paused", "1x250"),
				tenant(expiration, "unready", fmt.Sprintf("%dx250", soon)), reason("unready", "Ready", "Unavailable", "1x250"),
				tenant(expiration, "deleting", fmt.Sprintf("%dx250", soon)), reason("deleting", "Ready", "Deleting", "1x250"),
				tenant(expiration, "renewed", fmt.Sprintf("%dx250", soon+3600)),
				join(tenant(expiration, "expiring", fmt.Sprintf("%dx250", soon)), reason("expiring", "Ready", "Deleting", "1x250")).in("tenants-b"),
			),
			checks: []check{{7200, alert, nil}, {7230, alert, []alertLabels{tenantAlert("expiring"), tenantAlert("paused"), tenantAlert("unready")}}},
		},
		failover(alert, tenantAlert("a"), 3600, tenant(expiration, "a", "0")),
	}
}

func rotationStalled() []testCase {
	const alert = "LodiaRotationStalled"
	in := func(cp, reason, values string) batch {
		return tenant("lodia_controlplane_rotation", cp, values, "credentialrotation", cp+"-leak", "credential", "EtcdCA", "reason", reason)
	}
	want := func(cp, reason string) alertLabels {
		return tenantAlert(cp, "credentialrotation", cp+"-leak", "credential", "EtcdCA", "reason", reason)
	}
	return []testCase{
		{
			name: alert + " past 3 hours in one step or without a first one, and for no wait that the owner knows of",
			series: join(
				in("preparing", "Preparing", "1x380"), in("completing", "Completing", "1x380"),
				in("prepared", "Prepared", "1x380"), in("queued", "RotationInProgress", "1x380"),
				in("lost", "WaitingForCertificates", "1x380"), in("paused", "Paused", "1x380"),
				in("moving", "Preparing", "1x130 stale"), in("moving", "Completing", "_x131 1x250"),
				in("unchecked", "PolicyNotEnforced", "1x380"), in("orphaned", "ControlPlaneNotFound", "1x380"),
			),
			checks: []check{{10770, alert, nil}, {10800, alert, []alertLabels{want("preparing", "Preparing"), want("completing", "Completing"), want("unchecked", "PolicyNotEnforced"), want("orphaned", "ControlPlaneNotFound")}}},
		},
		failover(alert, want("a", "Completing"), 10800, in("a", "Completing", "1")),
	}
}

func rotationCutsNodesOff() []testCase {
	const alert = "LodiaRotationCutsNodesOff"
	const soon = 3*86400 + 3600
	ends := func(cp string, at int) batch {
		return tenant("lodia_controlplane_rotation_node_cutoff_timestamp_seconds", cp, fmt.Sprintf("%dx250", at), "credentialrotation", cp+"-lost", "credential", "ClusterCA")
	}
	want := func(cp string) alertLabels {
		return tenantAlert(cp, "credentialrotation", cp+"-lost", "credential", "ClusterCA")
	}
	return []testCase{
		{
			name:   alert + " on each side of 3 days",
			series: join(ends("soon", soon), ends("later", soon+3600)),
			checks: []check{{7200, alert, nil}, {7230, alert, []alertLabels{want("soon")}}},
		},
		failover(alert, want("a"), 3600, tenant("lodia_controlplane_rotation_node_cutoff_timestamp_seconds", "a", "0", "credentialrotation", "a-lost", "credential", "ClusterCA")),
	}
}

func backupNotReady() []testCase {
	const alert = "LodiaBackupNotReady"
	backup := func(cp, cause string) batch { return reason(cp, "BackupReady", cause, "1x130") }
	return []testCase{
		{
			name: alert + " for a late snapshot and for a failed restore, and its exclusions",
			series: join(
				backup("late", "BackupFailed"), backup("broken", "RehearsalFailed"),
				backup("pending", "SnapshotsPending"), backup("rehearsing", "Rehearsing"),
				backup("no-store", "NoBackupStore"),
				backup("paused", "BackupFailed"), reason("paused", "Progressing", "Paused", "1x130"),
				backup("deleting", "RehearsalFailed"), reason("deleting", "Ready", "Deleting", "1x130"),
				join(
					reason("late", "Progressing", "Paused", "1x130"), reason("broken", "Ready", "Deleting", "1x130"),
				).in("tenants-b"),
			),
			checks: []check{{1770, alert, nil}, {1800, alert, []alertLabels{tenantAlert("late"), tenantAlert("broken")}}},
		},
		{
			name:   alert + " counts its time over a change of the reason",
			series: join(reason("a", "BackupReady", "BackupFailed", "1x30 stale"), reason("a", "BackupReady", "RehearsalFailed", "_x30 1x40")),
			checks: []check{{1770, alert, nil}, {1800, alert, []alertLabels{tenantAlert("a")}}},
			asIs:   true,
		},
		failover(alert, tenantAlert("a"), 1800, reason("a", "BackupReady", "RehearsalFailed", "1")),
	}
}

func etcdSpaceNearQuota() []testCase {
	const alert = "LodiaEtcdSpaceNearQuota"
	const used, quota = "lodia_controlplane_datastore_db_size_in_use_bytes", "lodia_controlplane_datastore_quota_bytes"
	refilled := strings.TrimSpace(strings.Repeat("100+60x15 ", 10))
	return []testCase{
		{
			name: alert + " on each side of 80%",
			series: join(
				tenant(used, "near", "801x40"), tenant(quota, "near", "1000x40"),
				tenant(used, "at", "800x40"), tenant(quota, "at", "1000x40"),
			),
			checks: []check{{870, alert, nil}, {900, alert, []alertLabels{tenantAlert("near")}}},
		},
		{
			name: alert + " while an etcd fills again after each recovery, and never for one that filled once",
			series: join(
				tenant(used, "again", refilled), tenant(quota, "again", "1000x160"),
				tenant(used, "once", "300x19 950x5 100x133"), tenant(quota, "once", "1000x160"),
			),
			checks: []check{
				{1230, alert, nil}, {1260, alert, []alertLabels{tenantAlert("again")}},
				{1500, alert, []alertLabels{tenantAlert("again")}}, {4500, alert, []alertLabels{tenantAlert("again")}},
			},
		},
		failover(alert, tenantAlert("a"), 900, tenant(used, "a", "900"), tenant(quota, "a", "1000")),
	}
}

func etcdNoLeader() []testCase {
	const alert = "LodiaEtcdNoLeader"
	const hasLeader = "lodia_controlplane_datastore_has_leader"
	return []testCase{
		{
			name: alert + " on two samples and never on one",
			series: join(
				tenant(hasLeader, "two", "0 0 0 0 1x10"), tenant(hasLeader, "one", "0 0 1x12"),
				tenant(hasLeader, "ok", "1x14"), tenant("lodia_controlplane_datastore_quota_bytes", "unformed", "1000x14"),
			),
			checks: []check{{30, alert, nil}, {60, alert, []alertLabels{tenantAlert("two")}}, {90, alert, []alertLabels{tenantAlert("two")}}},
		},
		failover(alert, tenantAlert("a"), 300, tenant(hasLeader, "a", "0")),
	}
}

func memberRestore(alert, from, other, otherFrom string) []testCase {
	const restore = "lodia_controlplane_datastore_member_restore_timestamp_seconds"
	const day = 86400
	record := func(cp, values, from string) batch { return tenant(restore, cp, values, "from", from) }
	firing := func(from string, cps ...string) []alertLabels {
		labels := make([]alertLabels, len(cps))
		for i, cp := range cps {
			labels[i] = tenantAlert(cp, "from", from)
		}
		return labels
	}
	return []testCase{
		{
			name: alert + " for 24 hours and 4 minutes after its record, also while paused, never while deleting or without a record",
			series: join(
				record("restored", "0x2900", from),
				record("paused", "0x2900", from), reason("paused", "Progressing", "Paused", "1x2900"),
				record("deleting", "0x2900", from), reason("deleting", "Ready", "Deleting", "1x2900"),
				cond("unrestored", "Ready", "True", "1x2900"),
				join(record("restored", "0x2900", from), reason("restored", "Ready", "Deleting", "1x2900")).in("tenants-b"),
			),
			checks: []check{
				{0, alert, firing(from, "restored", "paused")},
				{day - 30, alert, firing(from, "restored", "paused")},
				{day + 210, alert, firing(from, "restored", "paused")},
				{day + 240, alert, nil},
			},
		},
		{
			name:   alert + " for 24 hours after a second record of its source",
			series: record("again", fmt.Sprintf("0x1440 %dx2900", day/2), from),
			checks: []check{
				{day + 240, alert, firing(from, "again")},
				{day/2 + day + 210, alert, firing(from, "again")},
				{day/2 + day + 240, alert, nil},
			},
		},
		{
			name: alert + " ends 4 minutes after a record of the other source, which fires " + other,
			series: join(
				record("changed", "0x120 stale", from),
				record("changed", "_x121 3600x200", otherFrom),
			),
			checks: []check{
				{3600, alert, firing(from, "changed")}, {3600, other, nil},
				{3630, alert, firing(from, "changed")}, {3630, other, firing(otherFrom, "changed")},
				{3840, alert, firing(from, "changed")},
				{3870, alert, nil}, {3870, other, firing(otherFrom, "changed")},
			},
		},
		failover(alert, tenantAlert("a", "from", from), 900, record("a", "0", from)),
	}
}

func controllerManagerHeld() []testCase {
	const alert = "LodiaControllerManagerHeld"
	return []testCase{
		{
			name: alert + " at its for, and never while paused",
			series: join(
				cond("held", "ControllerManagerHeld", "True", "1x40"),
				cond("not-held", "ControllerManagerHeld", "True", "0x40"),
				cond("paused", "ControllerManagerHeld", "True", "1x40"), reason("paused", "Progressing", "Paused", "1x40"),
				cond("deleting", "ControllerManagerHeld", "True", "1x40"), reason("deleting", "Ready", "Deleting", "1x40"),
				join(
					cond("held", "ControllerManagerHeld", "True", "1x40"),
					reason("held", "Progressing", "Paused", "1x40"), reason("held", "Ready", "Deleting", "1x40"),
				).in("tenants-b"),
			),
			checks: []check{{870, alert, nil}, {900, alert, []alertLabels{tenantAlert("held")}}},
		},
		failover(alert, tenantAlert("a"), 900, cond("a", "ControllerManagerHeld", "True", "1")),
	}
}

func controllerManagerHoldBlocked() []testCase {
	const alert = "LodiaControllerManagerHoldBlocked"
	return []testCase{
		{
			name: alert + " at its for, and never while paused",
			series: join(
				reason("blocked", "ControllerManagerHeld", "HoldBlocked", "1x10"),
				reason("not-held", "ControllerManagerHeld", "NotHeld", "1x10"),
				reason("paused", "ControllerManagerHeld", "HoldBlocked", "1x10"), reason("paused", "Progressing", "Paused", "1x10"),
				reason("deleting", "ControllerManagerHeld", "HoldBlocked", "1x10"), reason("deleting", "Ready", "Deleting", "1x10"),
				join(
					reason("blocked", "ControllerManagerHeld", "HoldBlocked", "1x10"),
					reason("blocked", "Progressing", "Paused", "1x10"), reason("blocked", "Ready", "Deleting", "1x10"),
				).in("tenants-b"),
			),
			checks: []check{{30, alert, nil}, {60, alert, []alertLabels{tenantAlert("blocked")}}},
		},
		failover(alert, tenantAlert("a"), 300, reason("a", "ControllerManagerHeld", "HoldBlocked", "1")),
	}
}

func upgradeFailed() []testCase {
	const alert = "LodiaUpgradeFailed"
	return []testCase{
		{
			name: alert + " at once, on either failure",
			series: join(
				reason("failed", "Progressing", "Failed", "1x10"),
				reason("maintenance", "Progressing", "MaintenanceFailed", "1x10"),
				reason("upgrading", "Progressing", "Upgrading", "1x10"),
				reason("deleting", "Progressing", "Failed", "1x10"), reason("deleting", "Ready", "Deleting", "1x10"),
				join(reason("failed", "Progressing", "Failed", "1x10"), reason("failed", "Ready", "Deleting", "1x10")).in("tenants-b"),
			),
			checks: []check{{0, alert, []alertLabels{tenantAlert("failed"), tenantAlert("maintenance")}}},
		},
		{
			name: alert + " at once, on a refusal while the tenant serves, one found before a hold, and on a class held at rest",
			series: join(
				reason("refused", "Progressing", "Failed", "1x10"), cond("refused", "Ready", "True", "1x10"), reason("refused", "Ready", "Refused", "1x10"),
				reason("before-hold", "Progressing", "Failed", "1x10"), cond("before-hold", "Ready", "True", "1x10"), reason("before-hold", "Ready", "RefusedBeforeHold", "1x10"),
				reason("held-class", "Progressing", "Failed", "1x10"), cond("held-class", "Ready", "True", "1x10"), reason("held-class", "Ready", "SecretNotFound", "1x10"),
				reason("idle", "Progressing", "Idle", "1x10"), cond("idle", "Ready", "True", "1x10"), reason("idle", "Ready", "Ready", "1x10"),
			),
			checks: []check{{0, alert, []alertLabels{tenantAlert("refused"), tenantAlert("before-hold"), tenantAlert("held-class")}}},
		},
		failover(alert, tenantAlert("a"), 300, reason("a", "Progressing", "Failed", "1")),
	}
}

func upgradeStalled() []testCase {
	const alert = "LodiaUpgradeStalled"
	return []testCase{
		{
			name: alert + " past 2 hours, across a step, and its exclusions",
			series: join(
				tenant(upgradeMetric, "stalled", "0x244 stale", "step", "Scheduler"),
				tenant(upgradeMetric, "stalled", "_x245 0x20", "step", "Addons"),
				reason("stalled", "Progressing", "Upgrading", "1x265"),
				tenant(upgradeMetric, "failed", "0x265", "step", "Addons"), reason("failed", "Progressing", "Failed", "1x265"),
				tenant(upgradeMetric, "maintenance", "0x265", "step", "Addons"),
				reason("maintenance", "Progressing", "MaintenanceFailed", "1x265"),
				tenant(upgradeMetric, "paused", "0x265", "step", "Addons"), reason("paused", "Progressing", "Paused", "1x265"),
				tenant(upgradeMetric, "deleting", "0x265", "step", "Addons"),
				reason("deleting", "Progressing", "Upgrading", "1x265"), reason("deleting", "Ready", "Deleting", "1x265"),
				join(
					tenant(upgradeMetric, "stalled", "0x265", "step", "Addons"),
					reason("stalled", "Progressing", "Paused", "1x265"), reason("stalled", "Ready", "Deleting", "1x265"),
				).in("tenants-b"),
			),
			checks: []check{
				{7200, alert, nil}, {7230, alert, []alertLabels{tenantAlert("stalled")}},
				{7500, alert, []alertLabels{tenantAlert("stalled")}},
			},
		},
		failover(alert, tenantAlert("a"), 7500, tenant(upgradeMetric, "a", "0", "step", "Addons")),
	}
}

func maintenanceHalted() []testCase {
	const alert = "LodiaMaintenanceHalted"
	const fleet = "lodia_fleet_max_concurrent_rollouts"
	halted := func(name string, fires bool, tenants ...batch) testCase {
		var want []alertLabels
		if fires {
			want = []alertLabels{alertOf()}
		}
		return testCase{
			name:   alert + " at N = 2 " + name,
			series: join(operator(fleet, "2x40"), join(tenants...)),
			checks: []check{{870, alert, nil}, {900, alert, want}},
		}
	}
	return []testCase{
		halted("fires on MaintenanceFailed and Unsupported", true, slot("failed", "MaintenanceFailed", 40), slot("other", "Unsupported", 40),
			reason("other", "Progressing", "TimeZoneUnsupported", "1x40").in("tenants-b")),
		halted("fires on MaintenanceFailed and Paused", true, slot("failed", "MaintenanceFailed", 40), slot("other", "Paused", 40)),
		halted("stays silent on MaintenanceFailed and Maintaining", false, slot("failed", "MaintenanceFailed", 40), slot("other", "Maintaining", 40)),
		halted("stays silent on MaintenanceFailed and TimeZoneUnsupported", false, slot("failed", "MaintenanceFailed", 40), slot("other", "TimeZoneUnsupported", 40)),
		halted("stays silent on one tenant in its slot and one without a slot", false, slot("failed", "MaintenanceFailed", 40), reason("other", "Progressing", "Idle", "1x40")),
		failover(alert, alertOf(), 900,
			operator(fleet, "2"),
			tenant(slotMetric, "failed", "0"), reason("failed", "Progressing", "MaintenanceFailed", "1"),
			tenant(slotMetric, "other", "0"), reason("other", "Progressing", "Unsupported", "1"),
		),
	}
}

func slot(cp, cause string, n int) batch {
	return join(
		reason(cp, "Progressing", cause, fmt.Sprintf("1x%d", n)),
		tenant(slotMetric, cp, fmt.Sprintf("0x%d", n)),
	)
}

func maintenanceSlotHeldLong() []testCase {
	const alert = "LodiaMaintenanceSlotHeldLong"
	return []testCase{
		{
			name: alert + " past an hour, but for MaintenanceFailed",
			series: join(
				slot("maintaining", "Maintaining", 130), slot("paused", "Paused", 130),
				slot("unsupported", "Unsupported", 130), slot("failed", "MaintenanceFailed", 130),
				slot("maintaining", "MaintenanceFailed", 130).in("tenants-b"),
			),
			checks: []check{
				{3600, alert, nil},
				{3630, alert, []alertLabels{tenantAlert("maintaining"), tenantAlert("paused"), tenantAlert("unsupported")}},
			},
		},
		failover(alert, tenantAlert("a"), 3900, tenant(slotMetric, "a", "0")),
	}
}

func reconcileErrors() []testCase {
	const alert = "LodiaReconcileErrors"
	const failures, total = "controller_runtime_reconcile_errors_total", "controller_runtime_reconcile_total"
	controlplane := operatorAlert("controller", "controlplane")
	reconciles := func(controller string, failed, succeeded int, prefix string, n int) batch {
		return join(
			operator(failures, fmt.Sprintf("%s0+%dx%d", prefix, failed, n), "controller", controller),
			operator(total, fmt.Sprintf("%s0+%dx%d", prefix, failed, n), "controller", controller, "result", "error"),
			operator(total, fmt.Sprintf("%s0+%dx%d", prefix, succeeded, n), "controller", controller, "result", "success"),
		)
	}
	return []testCase{
		{
			name: alert + " on each side of 5%, and without reconciles",
			series: join(
				reconciles("controlplane", 6, 94, "", 60), reconciles("health", 4, 96, "", 60), reconciles("tenant", 0, 0, "", 60),
			),
			checks: []check{
				{900, alert, nil}, {930, alert, []alertLabels{controlplane}}, {1500, alert, []alertLabels{controlplane}},
			},
		},
		{
			name: alert + " reads 15 minutes of reconciles",
			series: join(
				operator(failures, "0x20 6+6x80", "controller", "controlplane"),
				operator(total, "0x20 6+6x80", "controller", "controlplane", "result", "error"),
				operator(total, "0+100x20 2094+94x80", "controller", "controlplane", "result", "success"),
			),
			checks: []check{{1800, alert, nil}, {2400, alert, []alertLabels{controlplane}}},
		},
		{
			name: alert + " fires throughout a failover",
			series: join(
				operator(failures, "0+6x40 stale", "controller", "controlplane"),
				operator(total, "0+6x40 stale", "controller", "controlplane", "result", "error"),
				operator(total, "0+94x40 stale", "controller", "controlplane", "result", "success"),
				reconciles("controlplane", 6, 94, "_x48 ", 40).on(podB),
			),
			checks: throughout(alert, controlplane, 930, 1200, 1230, 1410, 1440, 1800),
		},
	}
}

func cacheBehind() []testCase {
	const alert = "LodiaCacheBehind"
	const behind = "lodia_cache_behind_seconds"
	waiting := []alertLabels{operatorAlert()}
	return []testCase{
		{
			name:   alert + " above 300 seconds in one of two pods, and for 4 minutes after that pod is gone",
			series: join(operator(behind, "0+30x12 stale"), operator(behind, "10x30").on(podB)),
			checks: []check{{300, alert, nil}, {330, alert, waiting}, {600, alert, waiting}, {630, alert, nil}},
		},
	}
}

func healthSamplingLate() []testCase {
	const alert = "LodiaHealthSamplingLate"
	const lag = "lodia_health_nodes_sample_lag_seconds"
	histogram := func(count, le5, le10 string) batch {
		return join(
			operator(lag+"_bucket", le5, "le", "5.0"),
			operator(lag+"_bucket", le10, "le", "10.0"),
			operator(lag+"_bucket", count, "le", "+Inf"),
			operator(lag+"_count", count),
		)
	}
	late := operatorAlert()
	return []testCase{
		{
			name:   alert + " on one pass more than 10 seconds late, for 10 minutes",
			series: histogram("100x9 101x60", "100x70", "100x70"),
			checks: []check{
				{270, alert, nil}, {300, alert, []alertLabels{late}}, {840, alert, []alertLabels{late}},
				{1080, alert, []alertLabels{late}}, {1800, alert, nil},
			},
		},
		{
			name:   alert + " stays silent on passes 10 seconds late and less",
			series: histogram("100x9 102x60", "100x9 101x60", "100x9 102x60"),
			checks: []check{{300, alert, nil}, {600, alert, nil}},
		},
		{
			name: alert + " stays silent when the histogram starts again at 0 in another pod",
			series: join(
				histogram("105x10 stale", "100x10 stale", "100x10 stale"),
				histogram("_x18 0+1x30", "_x18 0+1x30", "_x18 0+1x30").on(podB),
			),
			checks: silent(alert, 300, 540, 600, 900, 1200),
		},
		{
			name: alert + " fires throughout a failover",
			series: join(
				histogram("100x9 101x2 stale", "100x12 stale", "100x12 stale"),
				histogram("_x20 0x20", "_x20 0x20", "_x20 0x20").on(podB),
			),
			checks: throughout(alert, late, 300, 390, 420, 570, 600, 660),
		},
	}
}

func kubernetesEndOfSupport() []testCase {
	const alert = "LodiaKubernetesEndOfSupport"
	const support = "lodia_controlplane_kubernetes_end_of_support_timestamp_seconds"
	const days = 86400
	at := func(cp string, seconds int) batch { return tenant(support, cp, fmt.Sprintf("%dx250", seconds)) }
	return []testCase{
		{
			name: alert + " on each side of 30 days, past the date, also while paused or not Ready",
			series: join(
				at("near", 29*days), at("crossing", 30*days+3600), at("far", 31*days), at("past", 0),
				at("paused", 29*days), reason("paused", "Progressing", "Paused", "1x250"),
				at("unready", 29*days), reason("unready", "Ready", "Unavailable", "1x250"),
				at("deleting", 29*days), reason("deleting", "Ready", "Deleting", "1x250"),
				join(at("near", 29*days), reason("near", "Ready", "Deleting", "1x250")).in("tenants-b"),
			),
			checks: []check{
				{3570, alert, nil},
				{3600, alert, []alertLabels{tenantAlert("near"), tenantAlert("past"), tenantAlert("paused"), tenantAlert("unready")}},
				{7200, alert, []alertLabels{tenantAlert("near"), tenantAlert("past"), tenantAlert("paused"), tenantAlert("unready")}},
				{7230, alert, []alertLabels{tenantAlert("near"), tenantAlert("past"), tenantAlert("paused"), tenantAlert("unready"), tenantAlert("crossing")}},
			},
		},
		failover(alert, tenantAlert("a"), 3600, tenant(support, "a", fmt.Sprint(29*days))),
	}
}
