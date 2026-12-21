// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"testing"

	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestHealthWakesForItsEndpointAndWhetherAccessReadyIsTrue(t *testing.T) {
	waketest.Wakes(t, healthWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.endpoint.apiServer",
		"status.conditions[AccessReady].status[False→True]", "status.conditions[AccessReady].status[Unknown→True]",
		"status.conditions[AccessReady].status[True→False]", "status.conditions[AccessReady].status[True→Unknown]",
	)
}

func TestHealthsNodesWakeOnlyForWhetherAccessReadyIsTrue(t *testing.T) {
	waketest.Wakes(t, nodesWatch, "metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[AccessReady].status[False→True]", "status.conditions[AccessReady].status[Unknown→True]",
		"status.conditions[AccessReady].status[True→False]", "status.conditions[AccessReady].status[True→Unknown]",
	)
}
