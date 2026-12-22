// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/testenv"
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

func recorder(c client.WithWatch, reader client.Reader, latches *datastore.Latches) *datastore.Reconciler {
	return &datastore.Reconciler{Client: c, Reader: reader, Druid: newDruid(), OperatorNamespace: operatorNamespace, Network: network, Resources: defaultResources, Revision: revision, Clock: clock.RealClock{}, Latches: latches}
}

func pass(t *testing.T, r *datastore.Reconciler, cp *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
	t.Helper()
	return r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
}

func passOver(t *testing.T, r *datastore.Reconciler, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if result, err := pass(t, r, cp); err != nil || result.RequeueAfter != 0 {
		t.Fatalf("the pass returned %+v, %v, want neither a requeue nor an error", result, err)
	}
}

func waiting(t *testing.T, ns, name string, r *datastore.Reconciler) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := controlPlane(ns, name, "")
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	passOver(t, r, cp)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForTarget {
		t.Fatalf("DatastoreReady is %+v, want WaitingForTarget", c)
	}
	return getControlPlane(t, ns, name)
}

func liveRecord(t *testing.T, cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.MemberRestoreStatus {
	t.Helper()
	return getControlPlane(t, cp.Namespace, cp.Name).Status.MemberRestore
}

func wantRecord(t *testing.T, cp *lodiav1alpha1.ControlPlane, want lodiav1alpha1.MemberRestoreStatus) {
	t.Helper()
	got := liveRecord(t, cp)
	if got == (lodiav1alpha1.MemberRestoreStatus{}) || got.Member != want.Member || !got.DetectionTime.Equal(&want.DetectionTime) || got.From != want.From {
		t.Fatalf("status.memberRestore is %+v, want %+v", got, want)
	}
}

func unchanged(t *testing.T, cp *lodiav1alpha1.ControlPlane, during func()) {
	t.Helper()
	before := getControlPlane(t, cp.Namespace, cp.Name).ResourceVersion
	during()
	if after := getControlPlane(t, cp.Namespace, cp.Name).ResourceVersion; after != before {
		t.Fatalf("the ControlPlane moved from resourceVersion %s to %s, want nothing written", before, after)
	}
}

func tell(l *datastore.Latches, cp *lodiav1alpha1.ControlPlane, told lodiav1alpha1.MemberRestoreStatus) {
	datastore.Tell(l, client.ObjectKeyFromObject(cp), cp.UID, told)
}

func afterRead(during func()) client.WithWatch {
	var once sync.Once
	return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		err := c.Get(ctx, key, obj, opts...)
		if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && err == nil {
			once.Do(during)
		}
		return err
	}})
}

func rewrite(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	current := getControlPlane(t, cp.Namespace, cp.Name)
	condition, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, Message: "another manager's", ObservedGeneration: current.Generation, LastTransitionTime: metav1.Now()})
	if err != nil {
		t.Fatal(err)
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(), "kind": "ControlPlane",
		"metadata": map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":   map[string]any{"conditions": []any{condition}},
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner("test/other"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func wantConflict(t *testing.T, result ctrl.Result, err error) {
	t.Helper()
	if err != nil || result.RequeueAfter != consistency.Stale {
		t.Fatalf("the pass returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
}

func TestALatchIsRecordedOnceAndDropped(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	latches := datastore.NewLatches()
	r := recorder(k8s, k8s, latches)
	cp := waiting(t, ns, "once", r)
	told := toldAt("dev-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots)
	tell(latches, cp, told)
	passOver(t, r, cp)
	wantRecord(t, cp, told)
	unchanged(t, cp, func() { passOver(t, r, cp) })
	if got := datastore.Latched(latches, client.ObjectKeyFromObject(cp)); got != nil {
		t.Errorf("the latch %+v stays after a pass found its record, want it dropped", got)
	}
}

func TestASamplerPassSendsNoLatchOfAnotherUID(t *testing.T) {
	t.Parallel()
	cp, _ := sampledControlPlane("recreated", "uid-new")
	key := client.ObjectKeyFromObject(cp)
	r, _ := sampler(cp)
	datastore.Tell(r.Latches, key, "uid-old", toldAt("dev-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	read := make(chan struct{})
	go func() {
		defer close(read)
		select {
		case e := <-datastore.Told(r.Latches):
			t.Errorf("a sampler pass on UID uid-new sent %s for a latch of UID uid-old", client.ObjectKeyFromObject(e.Object))
		case <-ctx.Done():
		}
	}()
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	<-read
}

func TestAPassOnACacheBehindDatastoresLastWriteSendsNoRequest(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "behind", "")
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	var requests testenv.Requests
	server := requests.Server(k8s)
	r := recorder(server, server, datastore.NewLatches())
	r.Record = testenv.Behind(t, cp)
	result, err := pass(t, r, cp)
	if err != nil || result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind Datastore's last write returned %+v, %v after %d requests, want a requeue after %s and none", result, err, requests.Sent(), consistency.Stale)
	}
}

func TestAFinalizerTheCacheLacksStays(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	r := recorder(k8s, k8s, datastore.NewLatches())
	cp := waiting(t, ns, "kept", r)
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
	r.Client = caching(stale)
	result, err := pass(t, r, cp)
	if err != nil || result.RequeueAfter != consistency.Stale {
		t.Fatalf("a pass whose cache lacks a finalizer returned %+v, %v, want a requeue after %s", result, err, consistency.Stale)
	}
	if got := getControlPlane(t, ns, cp.Name).Finalizers; len(got) != 1 || got[0] != "example.com/keep" {
		t.Fatalf("the finalizers are %v, want example.com/keep alone", got)
	}
	passOver(t, recorder(k8s, k8s, datastore.NewLatches()), cp)
	if got := getControlPlane(t, ns, cp.Name).Finalizers; len(got) != 2 || got[0] != "example.com/keep" || got[1] != lodiav1alpha1.DatastoreFinalizer {
		t.Errorf("the finalizers are %v, want example.com/keep and %s", got, lodiav1alpha1.DatastoreFinalizer)
	}
}
