// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestAWorkloadIsRolledOutOnlyOnceItsControllerHasSeenItsGeneration(t *testing.T) {
	for _, c := range []struct {
		name string
		kind string
		w    object
		want bool
	}{
		{"a Deployment up at the generation its controller has seen", "Deployment", object{generation: 2, observedGeneration: 2, replicas: new(int32(2)), updated: 2, available: 2}, true},
		{"a Deployment up at a generation its controller has not seen", "Deployment", object{generation: 2, observedGeneration: 1, replicas: new(int32(2)), updated: 2, available: 2}, false},
		{"a DaemonSet up at the generation its controller has seen", "DaemonSet", object{generation: 2, observedGeneration: 2, desiredNumberScheduled: 3, updated: 3, available: 3}, true},
		{"a DaemonSet up at a generation its controller has not seen", "DaemonSet", object{generation: 2, observedGeneration: 1, desiredNumberScheduled: 3, updated: 3, available: 3}, false},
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

func TestAWorkloadWhoseReadIsRefusedIsNotReportedMissing(t *testing.T) {
	inventory := inventoryListing(t, []entry{configMap, dns})
	api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/configmaps/"+inventoryName):
			answering(inventory).ServeHTTP(w, r)
		case strings.Contains(r.URL.Path, "/deployments/"):
			answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden)(w, r)
		default:
			answering([]byte(`{"metadata":{"uid":"7a3c","resourceVersion":"42","managedFields":[{"manager":"`+FieldManager+`","operation":"Apply"}]}}`)).ServeHTTP(w, r)
		}
	}))
	if _, refused, _, err := applyInventory(t.Context(), api, heldObjects()); err != nil || len(refused) != 1 || refused[0].entry != dns {
		t.Fatalf("the writes met the refusals %v and returned %v, want the one of %s", refused, err, dns)
	}
	if rolled, err := rollout(t.Context(), api, &lodiav1alpha1.ControlPlane{}, []entry{dns}, nil); err == nil {
		t.Errorf("AddonsAvailable is %+v, want the refusal of the read", rolled)
	}
}
