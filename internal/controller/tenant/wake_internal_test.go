// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"testing"

	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTenantWakesForWhatItReads(t *testing.T) {
	t.Parallel()
	waketest.Wakes(t, tenantWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.target.version", "status.target.operatorRevision",
		"status.components.apiServer.version", "status.components.controllerManager.version", "status.components.scheduler.version",
		"status.components.apiServer.restartTime", "status.components.controllerManager.restartTime", "status.memberRestore.completionTime",
		"status.endpoint", "status.conditions[APIServerReady].status", "status.conditions[APIServerReady].observedGeneration",
	)
}
