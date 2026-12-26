// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"testing"

	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTheBuilderWakesForAllButTheMessagesOfItsOwnConditions(t *testing.T) {
	waketest.WakesButFor(t, ownWatch,
		"status.conditions[CertificatesReady].message", "status.conditions[CAValidityAcceptable].message",
		"status.conditions[DatastoreReady].message", "status.conditions[APIServerReady].message",
		"status.conditions[RoutesReady].message", "status.conditions[LoadBalancerReady].message",
		"status.conditions[Progressing].message", "status.conditions[Ready].message",
	)
}
