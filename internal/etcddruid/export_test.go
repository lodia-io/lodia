// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"k8s.io/utils/clock"
)

const SpecReconcileBound = specReconcileBound

func (m *Memory) InFlight(clk clock.PassiveClock, etcd *druidv1alpha1.Etcd) bool {
	return m.inFlight(clk, etcd)
}
