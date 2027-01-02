// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"testing"

	"go.lodia.io/lodia/internal/wake"
	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestAChangeOfTheControlPlaneWakesThePassOnlyWhereItChangesIt(t *testing.T) {
	waketest.Wakes(t, wake.On(reads, wakes), "metadata.uid", "metadata.deletionTimestamp", "spec.paused", "status.conditions[DatastoreReady].reason")
}
