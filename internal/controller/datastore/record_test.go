// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/controlplane"
)

var restoredAt = time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)

func toldAt(member string, at time.Time, from lodiav1alpha1.MemberRestoreFrom) lodiav1alpha1.MemberRestoreStatus {
	return lodiav1alpha1.MemberRestoreStatus{Member: member, DetectionTime: metav1.NewTime(at), From: from}
}

func leftAlone(t *testing.T) string {
	t.Helper()
	ns := namespace(t)
	leave(ns)
	return ns
}

func passOver(t *testing.T, r *controlplane.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if result, err := passOf(t, r, cp.Namespace, cp.Name); err != nil || result.RequeueAfter != time.Minute {
		t.Fatalf("the pass returned %+v, %v, want the minute of the certificates and no error", result, err)
	}
}

func waiting(t *testing.T, ns, name string, r *controlplane.Reconciler) *lodiav1alpha1.ControlPlane {
	t.Helper()
	create(t, controlPlane(ns, name, "missing"))
	buildertest.Decide(t, r, getControlPlane(t, ns, name))
	passOver(t, r, getControlPlane(t, ns, name))
	if c := meta.FindStatusCondition(getControlPlane(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Reason != lodiav1alpha1.ReasonDatastoreClassNotFound {
		t.Fatalf("DatastoreReady is %+v, want %s", c, lodiav1alpha1.ReasonDatastoreClassNotFound)
	}
	return getControlPlane(t, ns, name)
}

func liveRecord(t *testing.T, cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.MemberRestoreStatus {
	t.Helper()
	return getControlPlane(t, cp.Namespace, cp.Name).Status.MemberRestore
}

func unchanged(t *testing.T, cp *lodiav1alpha1.ControlPlane, during func()) {
	t.Helper()
	before := getControlPlane(t, cp.Namespace, cp.Name).ResourceVersion
	during()
	if after := getControlPlane(t, cp.Namespace, cp.Name).ResourceVersion; after != before {
		t.Fatalf("the ControlPlane moved from resourceVersion %s to %s, want nothing written", before, after)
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

func wantConflict(t *testing.T, result ctrl.Result, err error) {
	t.Helper()
	if err != nil || result.RequeueAfter != consistency.Stale {
		t.Fatalf("the pass returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
}

func TestAFinalizerTheCacheLacksStays(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := waiting(t, ns, "kept", operatorAt(k8s, revision))
	controllerutil.RemoveFinalizer(cp, lodiav1alpha1.DatastoreFinalizer)
	if err := k8s.Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	stale := cp.DeepCopy()
	held := stale.DeepCopy()
	held.Finalizers = []string{"example.com/keep"}
	if err := k8s.Update(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	result, err := passOf(t, operatorAt(caching(stale), revision), ns, cp.Name)
	if err != nil || result.RequeueAfter != consistency.Stale {
		t.Fatalf("a pass whose cache lacks a finalizer returned %+v, %v, want a requeue after %s", result, err, consistency.Stale)
	}
	if got := getControlPlane(t, ns, cp.Name).Finalizers; len(got) != 1 || got[0] != "example.com/keep" {
		t.Fatalf("the finalizers are %v, want example.com/keep alone", got)
	}
	passOver(t, operatorAt(k8s, revision), cp)
	if got := getControlPlane(t, ns, cp.Name).Finalizers; len(got) != 2 || got[0] != "example.com/keep" || got[1] != lodiav1alpha1.DatastoreFinalizer {
		t.Errorf("the finalizers are %v, want example.com/keep and %s", got, lodiav1alpha1.DatastoreFinalizer)
	}
}
