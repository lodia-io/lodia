// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"testing"

	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTenantWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, tenantWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.target.version", "status.target.operatorRevision",
		"status.components.apiServer.version", "status.components.controllerManager.version", "status.components.scheduler.version",
		"status.components.apiServer.clientTrustReductionTime", "status.components.apiServer.memberRestoreDetectionTime",
		"status.endpoint", "status.conditions[APIServerReady].status", "status.conditions[APIServerReady].observedGeneration",
		"status.conditions[AccessReady].status", "status.conditions[AccessReady].reason",
		"status.addons", "status.conditions[AddonsApplied].status", "status.conditions[AddonsApplied].reason",
	)
}
