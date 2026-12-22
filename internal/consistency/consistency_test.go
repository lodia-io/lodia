// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package consistency_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
)

const uid = types.UID("5e1f7c3a-0000-4000-8000-000000000002")

var controlPlanes = schema.GroupResource{Group: "lodia.io", Resource: "controlplanes"}

type server struct {
	stored *lodiav1alpha1.ControlPlane
	reads  int
}

func (s *server) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	s.reads++
	if s.stored == nil {
		return apierrors.NewNotFound(controlPlanes, key.Name)
	}
	s.stored.DeepCopyInto(obj.(*lodiav1alpha1.ControlPlane))
	return nil
}

func (s *server) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("not listed")
}

func at(version string) *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: uid, ResourceVersion: version, Finalizers: []string{"test.lodia.io/keep"}}}
}

func deleting(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	cp.DeletionTimestamp = new(metav1.Now())
	return cp
}

func bare(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	cp.Finalizers = nil
	return cp
}

func ofAnother(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	cp.UID = "5e1f7c3a-0000-4000-8000-0000000000ff"
	return cp
}

func TestTheCachedCopyIsUsableOnceItHoldsTheControllersLastWrite(t *testing.T) {
	conflict := apierrors.NewConflict(controlPlanes, "dev", errors.New("the object has been modified"))
	invalid := apierrors.NewInvalid(schema.GroupKind{Group: "lodia.io", Kind: "ControlPlane"}, "dev", field.ErrorList{field.Invalid(field.NewPath("status", "conditions"), "x", "refused")})
	for _, c := range []struct {
		name   string
		writes func(w *consistency.Writes)
		cached *lodiav1alpha1.ControlPlane
		reads  int
		usable bool
	}{
		{"no record", func(*consistency.Writes) {}, at("12"), 1, true},
		{"no record and a cache behind the API server", func(*consistency.Writes) {}, at("11"), 1, false},
		{"a record of a predecessor of the name", func(w *consistency.Writes) { w.Wrote(ofAnother(at("11")), nil) }, at("11"), 1, false},
		{"a write that the cache holds", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, at("11"), 0, true},
		{"a write that the cache holds with a later one", func(w *consistency.Writes) { w.Wrote(at("10"), nil) }, at("11"), 0, true},
		{"a write that the cache is behind", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, at("10"), 0, false},
		{"a write that conflicted on the cached version", func(w *consistency.Writes) { w.Wrote(at("11"), conflict) }, at("11"), 0, false},
		{"a write that conflicted on an earlier version", func(w *consistency.Writes) { w.Wrote(at("11"), conflict) }, at("12"), 0, true},
		{"a refused write", func(w *consistency.Writes) { w.Wrote(at("11"), nil); w.Wrote(at("11"), invalid) }, at("11"), 0, true},
		{"a write that the API server failed", func(w *consistency.Writes) {
			w.Wrote(at("11"), nil)
			w.Wrote(at("11"), apierrors.NewServiceUnavailable("etcdserver: request timed out"))
		}, at("11"), 1, false},
		{"a write whose answer is lost", func(w *consistency.Writes) { w.Wrote(at("11"), nil); w.Wrote(at("11"), context.DeadlineExceeded) }, at("11"), 1, false},
		{"a name that the cache no longer held", func(w *consistency.Writes) {
			w.Wrote(at("11"), nil)
			w.Forget(types.NamespacedName{Namespace: "team-a", Name: "dev"})
		}, at("11"), 1, false},
		{"an object being deleted", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, deleting(at("11")), 1, true},
		{"an object without a finalizer", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, bare(at("11")), 1, true},
		{"an object without a finalizer behind the write", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, bare(at("10")), 1, false},
		{"a cached version that does not parse", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, at("x11"), 0, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &server{stored: at("12")}
			w := &consistency.Writes{}
			c.writes(w)
			usable, err := w.Usable(t.Context(), s, c.cached)
			if err != nil {
				t.Fatal(err)
			}
			if usable != c.usable || s.reads != c.reads {
				t.Errorf("usable %t after %d reads, want %t after %d", usable, s.reads, c.usable, c.reads)
			}
		})
	}
}

func TestALiveVersionIsRecorded(t *testing.T) {
	s := &server{stored: at("12")}
	w := &consistency.Writes{}
	for _, version := range []string{"10", "11"} {
		if usable, err := w.Usable(t.Context(), s, at(version)); err != nil || usable {
			t.Errorf("a cached copy at %s, older than the live one, gave %t, %v, want false", version, usable, err)
		}
	}
	if usable, err := w.Usable(t.Context(), s, at("12")); err != nil || !usable {
		t.Errorf("a cached copy at the live one gave %t, %v, want true", usable, err)
	}
	if s.reads != 1 {
		t.Errorf("%d reads, want the first alone", s.reads)
	}
}

func TestANameThatAnotherUIDHoldsFails(t *testing.T) {
	for name, writes := range map[string]func(w *consistency.Writes){
		"without a record":                  func(*consistency.Writes) {},
		"a predecessor without a finalizer": func(w *consistency.Writes) { w.Wrote(at("11"), nil) },
	} {
		t.Run(name, func(t *testing.T) {
			w := &consistency.Writes{}
			writes(w)
			if usable, err := w.Usable(t.Context(), &server{stored: ofAnother(at("12"))}, bare(at("11"))); err == nil || usable {
				t.Errorf("a predecessor whose name has a successor gave %t, %v, want an error", usable, err)
			}
		})
	}
}

func TestANameTheAPIServerNoLongerHasFails(t *testing.T) {
	w := &consistency.Writes{}
	if usable, err := w.Usable(t.Context(), &server{}, at("10")); !apierrors.IsNotFound(err) || usable {
		t.Errorf("a deleted ControlPlane gave %t, %v, want NotFound", usable, err)
	}
}

func TestAPassThatOnlyConflictedComesBackWithoutAnErrorAndAnyOtherErrorStays(t *testing.T) {
	refused, gone := apierrors.NewConflict(controlPlanes, "dev", errors.New("the object has been modified")), apierrors.NewNotFound(controlPlanes, "dev")
	conflict := consistency.Locked(refused)
	if !apierrors.IsConflict(conflict) {
		t.Errorf("a marked conflict is %v to its caller", conflict)
	}
	found, back := ctrl.Result{RequeueAfter: time.Minute}, ctrl.Result{RequeueAfter: consistency.Stale}
	for _, c := range []struct {
		name   string
		err    error
		result ctrl.Result
		want   error
	}{
		{"no error", consistency.Locked(nil), found, nil},
		{"a conflict", conflict, back, nil},
		{"a conflict with a context", fmt.Errorf("write the status: %w", conflict), back, nil},
		{"two conflicts", errors.Join(conflict, fmt.Errorf("remove the finalizer: %w", conflict)), back, nil},
		{"another error", consistency.Locked(gone), found, gone},
		{"another error beside a conflict", errors.Join(gone, conflict), found, gone},
		{"the conflict of a server-side apply over a field", refused, found, refused},
	} {
		t.Run(c.name, func(t *testing.T) {
			result, err := found, c.err
			consistency.ComeBack(&result, &err)
			if result != c.result || !errors.Is(err, c.want) || errors.Is(err, conflict) {
				t.Errorf("the pass ends with %+v, %v, want %+v, %v", result, err, c.result, c.want)
			}
		})
	}
}
