// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTenantWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, tenantWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.target.version", "status.target.operatorRevision",
		"status.components.apiServer.version", "status.components.controllerManager.version", "status.components.scheduler.version",
		"status.components.apiServer.clientTrustReductionTime", "status.memberRestore.completionTime",
		"status.endpoint", "status.conditions[APIServerReady].status", "status.conditions[APIServerReady].observedGeneration",
	)
}

func TestTenantDoesNotWakeForWhatItWrote(t *testing.T) {
	before, after := waketest.Full(), waketest.Full()
	after.ResourceVersion = "2"
	after.Status.Addons.Version, after.Status.Addons.Endpoint = "v1.99.0", lodiav1alpha1.EndpointStatus{}
	for _, c := range []metav1.Condition{
		{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady},
		{Type: lodiav1alpha1.ConditionAddonsApplied, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonApplied},
	} {
		if !meta.SetStatusCondition(&after.Status.Conditions, c) {
			t.Fatalf("%s is as it was before the write", c.Type)
		}
	}

	if tenantWatch.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}) {
		t.Error("a write of Tenant's own status wakes it")
	}
}
