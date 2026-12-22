// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestANewControlPlaneStillGetsReconcilingFromDatastore(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	createClass(t, newClass("new", "Retain"))
	events, err := k8s.Watch(t.Context(), &lodiav1alpha1.ControlPlaneList{}, client.InNamespace(ns))
	if err != nil {
		t.Fatal(err)
	}
	defer events.Stop()
	create(t, controlPlane(ns, "dev", "new"))
	for {
		select {
		case event := <-events.ResultChan():
			fresh, ok := event.Object.(*lodiav1alpha1.ControlPlane)
			if !ok || event.Type != watch.Modified {
				continue
			}
			c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			if c == nil {
				continue
			}
			if c.Status != metav1.ConditionUnknown || c.Reason != lodiav1alpha1.ReasonReconciling {
				t.Errorf("the first DatastoreReady is %+v, want Unknown/%s", c, lodiav1alpha1.ReasonReconciling)
			}
			return
		case <-time.After(30 * time.Second):
			t.Fatal("no DatastoreReady was written")
		}
	}
}

func caching(cp *lodiav1alpha1.ControlPlane) client.WithWatch {
	return interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				cp.DeepCopyInto(plane)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}
