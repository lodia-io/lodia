// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAWorkloadIsRolledOutOnlyOnceItsControllerHasSeenItsGeneration(t *testing.T) {
	for _, c := range []struct {
		name string
		kind string
		w    workload
		want bool
	}{
		{"a Deployment up at the generation its controller has seen", "Deployment", workload{generation: 2, observedGeneration: 2, replicas: new(int32(2)), updated: 2, available: 2}, true},
		{"a Deployment up at a generation its controller has not seen", "Deployment", workload{generation: 2, observedGeneration: 1, replicas: new(int32(2)), updated: 2, available: 2}, false},
		{"a DaemonSet up at the generation its controller has seen", "DaemonSet", workload{generation: 2, observedGeneration: 2, desiredNumberScheduled: 3, updated: 3, available: 3}, true},
		{"a DaemonSet up at a generation its controller has not seen", "DaemonSet", workload{generation: 2, observedGeneration: 1, desiredNumberScheduled: 3, updated: 3, available: 3}, false},
	} {
		if _, _, done := rolledOut(c.kind, &c.w); done != c.want {
			t.Errorf("%s is rolled out: %t, want %t", c.name, done, c.want)
		}
	}
}

func TestWhileARolloutIsPendingTheNextPassComesAfterAMinuteAndNeverAfterMoreThanThePeriod(t *testing.T) {
	for _, c := range []struct {
		name      string
		available metav1.ConditionStatus
		period    time.Duration
		want      time.Duration
	}{
		{"a rollout pending, a period of an hour", metav1.ConditionFalse, time.Hour, time.Minute},
		{"a rollout pending, a period under a minute", metav1.ConditionFalse, 10 * time.Second, 10 * time.Second},
		{"every addon available", metav1.ConditionTrue, time.Hour, time.Hour},
	} {
		got := (&Reconciler{ApplyPeriod: c.period}).next(metav1.Condition{Status: c.available}).RequeueAfter
		if got != c.want {
			t.Errorf("%s: the next pass comes after %v, want %v", c.name, got, c.want)
		}
	}
}
