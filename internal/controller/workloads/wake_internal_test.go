// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/event"

	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestWorkloadsWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, workloadsWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.target.version", "status.target.operatorRevision", "status.datastore.etcdServers", "status.memberRestore", "status.restore",
		"status.conditions[CertificatesReady].status", "status.conditions[CertificatesReady].observedGeneration",
		"status.conditions[DatastoreReady].status", "status.conditions[DatastoreReady].observedGeneration",
		"status.conditions[AddonsApplied].status", "status.conditions[AddonsApplied].observedGeneration",
		"status.conditions[ControllerManagerHeld].status",
		"status.components.apiServer.version", "status.components.apiServer.memberRestoreDetectionTime", "status.components.apiServer.clientTrustReductionTime",
		"status.endpoint", "status.serviceAccount",
		"status.conditions[APIServerReady].status", "status.conditions[APIServerReady].reason", "status.conditions[APIServerReady].observedGeneration",
		"status.conditions[RoutesReady].status", "status.conditions[RoutesReady].reason",
		"status.conditions[LoadBalancerReady].status", "status.conditions[LoadBalancerReady].reason",
	)
}

func TestTheReplacementsWakeOnlyForADeletionOrAnotherUID(t *testing.T) {
	if replaced.Create(event.CreateEvent{Object: waketest.Full()}) || !replaced.Delete(event.DeleteEvent{Object: waketest.Full()}) {
		t.Error("the replacements wake for a creation, or not for a deletion")
	}
	waketest.Wakes(t, replaced, "metadata.uid")
}

func TestARehearsalWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, rehearsalWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.kubernetes.upgrade.step", "status.target.version", "status.endpoint", "status.datastore.etcdServers", "status.serviceAccount.issuers",
		"status.conditions[Rehearsed].status", "status.conditions[Rehearsed].reason", "status.conditions[Rehearsed].observedGeneration",
		"status.rehearsal",
	)
}
