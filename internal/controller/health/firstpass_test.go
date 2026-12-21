// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health_test

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

var healthConditions = []string{lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading}

func TestANewControlPlaneStillGetsReconcilingFromHealth(t *testing.T) {
	ns := namespace(t)
	events, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(ns))
	if err != nil {
		t.Fatal(err)
	}
	defer events.Stop()
	controlPlaneIn(t, ns, lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}})
	for {
		select {
		case event := <-events.ResultChan():
			fresh, ok := event.Object.(*lodiav1alpha1.ControlPlane)
			if !ok || event.Type != watch.Modified || meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReachable) == nil && meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionControllersLeading) == nil {
				continue
			}
			for _, conditionType := range healthConditions {
				if c := meta.FindStatusCondition(fresh.Status.Conditions, conditionType); c == nil || c.Status != metav1.ConditionUnknown || c.Reason != lodiav1alpha1.ReasonReconciling {
					t.Errorf("the first %s is %+v, want Unknown/%s", conditionType, c, lodiav1alpha1.ReasonReconciling)
				}
			}
			return
		case <-time.After(30 * time.Second):
			t.Fatal("no condition of Health's was written")
		}
	}
}
