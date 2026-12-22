// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health_test

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/testenv"
)

func TestHealthsFirstWriteIsWhatItFound(t *testing.T) {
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
			if !ok || event.Type != watch.Modified || len(fresh.Status.Conditions) == 0 {
				continue
			}
			for conditionType, reason := range map[string]string{
				lodiav1alpha1.ConditionReachable:          lodiav1alpha1.ReasonWaitingForEndpoint,
				lodiav1alpha1.ConditionControllersLeading: lodiav1alpha1.ReasonWaitingForAccess,
			} {
				if c := meta.FindStatusCondition(fresh.Status.Conditions, conditionType); c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason {
					t.Errorf("the first %s is %+v, want False/%s", conditionType, c, reason)
				}
			}
			return
		case <-time.After(30 * time.Second):
			t.Fatal("no condition of Health's was written")
		}
	}
}

func TestAConditionThatHealthsFirstPassCannotLookAtSaysSoInTheSameWrite(t *testing.T) {
	cp := controlPlane(t)
	setAccess(t, cp)
	testenv.Eventually(t, func() error {
		return expectLeading(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess, "waiting for Lodia's kubeconfig, Secret dev-lodia-kubeconfig")
	})
	pause(t, cp)
	e := serve(t)
	writeBundle(t, cp, e)
	publish(t, cp, e)
	unreachable, err := kubeconfigOf("https://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	writeKubeconfig(t, cp, unreachable)
	bare := get(t, cp)
	meta.RemoveStatusCondition(&bare.Status.Conditions, lodiav1alpha1.ConditionReachable)
	meta.RemoveStatusCondition(&bare.Status.Conditions, lodiav1alpha1.ConditionControllersLeading)
	if err := k8s.Status().Update(t.Context(), bare); err != nil {
		t.Fatal(err)
	}

	writes := 0
	probe := &health.Reconciler{Reader: k8s, Secrets: k8s, FailureThreshold: failureThreshold, DialContext: dialService, Period: time.Hour, Timeout: time.Second, Clock: clock.RealClock{}}
	probe.Client = interceptor.NewClient(unpaused(t, cp), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			writes++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	reconcile(t, probe, cp)
	if err := expect(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable, e.answered()); err != nil {
		t.Error(err)
	}
	if err := expectLeading(t, cp, metav1.ConditionUnknown, lodiav1alpha1.ReasonReconciling, "the first pass has not finished"); err != nil {
		t.Error(err)
	}
	if writes != 1 {
		t.Errorf("the first pass wrote its status %d times, want once", writes)
	}
}
