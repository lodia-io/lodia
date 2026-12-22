// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"
	"time"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	"go.lodia.io/lodia/internal/etcddruid"
)

func running(state druidapicommon.LastOperationState) *druidv1alpha1.Etcd {
	return &druidv1alpha1.Etcd{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"},
		Status:     druidv1alpha1.EtcdStatus{LastOperation: &druidapicommon.LastOperation{RunID: "y", Type: druidv1alpha1.LastOperationTypeReconcile, State: state}},
	}
}

func TestASightingIsDroppedWithItsRun(t *testing.T) {
	first := time.Now()
	for _, ended := range []*druidv1alpha1.Etcd{
		running(druidv1alpha1.LastOperationStateSucceeded),
		running(druidv1alpha1.LastOperationStateError),
		{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}},
	} {
		now, memory := clocktesting.NewFakePassiveClock(first), &etcddruid.Memory{}
		if !memory.InFlight(now, running(druidv1alpha1.LastOperationStateProcessing)) {
			t.Fatal("an Etcd Processing under a run ID the record does not name is not in flight")
		}
		if memory.InFlight(now, ended) {
			t.Errorf("an Etcd whose last operation is %+v is in flight", ended.Status.LastOperation)
		}
		now.SetTime(first.Add(etcddruid.SpecReconcileBound))
		if !memory.InFlight(now, running(druidv1alpha1.LastOperationStateProcessing)) {
			t.Errorf("a run seen after the last operation was %+v counts from a sighting before it", ended.Status.LastOperation)
		}
	}
}

func TestTheWaitEndsAtTheBoundFromTheFirstSighting(t *testing.T) {
	first := time.Now()
	now, memory := clocktesting.NewFakePassiveClock(first), &etcddruid.Memory{}
	for _, at := range []time.Duration{0, etcddruid.SpecReconcileBound - time.Nanosecond} {
		now.SetTime(first.Add(at))
		if !memory.InFlight(now, running(druidv1alpha1.LastOperationStateProcessing)) {
			t.Errorf("a run first seen %s ago is not in flight", at)
		}
	}
	now.SetTime(first.Add(etcddruid.SpecReconcileBound))
	if memory.InFlight(now, running(druidv1alpha1.LastOperationStateProcessing)) {
		t.Errorf("a run first seen %s ago is in flight", etcddruid.SpecReconcileBound)
	}
}
