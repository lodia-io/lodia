// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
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
	"go.lodia.io/lodia/internal/controller/datastore"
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

func TestARecordIsDecidedAgainUntilAPassFindsIt(t *testing.T) {
	t.Parallel()
	injected := errors.New("injected: the API server did not answer")
	for _, row := range []struct {
		name  string
		write func(send func() error) error
		err   error
	}{
		{"landed", func(send func() error) error { return send() }, nil},
		{"unsent", func(func() error) error { return injected }, injected},
		{"unanswered", func(send func() error) error { return errors.Join(send(), injected) }, injected},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ns := leftAlone(t)
			r := operatorAt(k8s, revision)
			cp := waiting(t, ns, row.name, r)
			told := toldAt(row.name+"-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots)
			tell(r.Datastore.Latches, cp, told)
			r.Client = interceptor.NewClient(k8s, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				return row.write(func() error { return c.SubResource(subResource).Patch(ctx, obj, patch, opts...) })
			}})
			buildertest.Drive(r)
			if _, err := passOf(t, r, ns, row.name); !errors.Is(err, row.err) {
				t.Fatalf("the pass returned %v, want %v", err, row.err)
			}
			r.Client = k8s
			buildertest.Drive(r)
			mustPass(t, r, ns, row.name)
			wantRecord(t, cp, told)
			passOver(t, r, cp)
			if got := datastore.Latched(r.Datastore.Latches, client.ObjectKeyFromObject(cp)); got != nil {
				t.Errorf("the latch %+v stays after a pass found its record, want it dropped", got)
			}
			unchanged(t, cp, func() { passOver(t, r, cp) })
			wantRecord(t, cp, told)
		})
	}
}

func TestARestoreToldOfAPausedOrDeletedTenantIsNotRecorded(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*testing.T, *lodiav1alpha1.ControlPlane){
		"paused": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { setPaused(t, cp.Namespace, cp.Name, true) },
		"deleted": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			controllerutil.AddFinalizer(cp, "example.com/keep")
			if err := errors.Join(k8s.Update(t.Context(), cp), k8s.Delete(t.Context(), cp)); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ns := leftAlone(t)
			r := operatorAt(k8s, revision)
			cp := waiting(t, ns, name, r)
			change(t, cp)
			tell(r.Datastore.Latches, cp, toldAt(name+"-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots))
			mustPass(t, r, cp.Namespace, cp.Name)
			if got := liveRecord(t, cp); got != (lodiav1alpha1.MemberRestoreStatus{}) {
				t.Errorf("the pass recorded %+v, want nothing", got)
			}
		})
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
