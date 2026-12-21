// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package consistency_test

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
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
	return &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: uid, ResourceVersion: version}}
}

func deleting(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	cp.DeletionTimestamp = new(metav1.Now())
	return cp
}

func ofAnother(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	cp.UID = "5e1f7c3a-0000-4000-8000-0000000000ff"
	return cp
}

func TestACopyComesFromTheCacheOnceItHoldsTheControllersLastWrite(t *testing.T) {
	conflict := apierrors.NewConflict(controlPlanes, "dev", errors.New("the object has been modified"))
	invalid := apierrors.NewInvalid(schema.GroupKind{Group: "lodia.io", Kind: "ControlPlane"}, "dev", field.ErrorList{field.Invalid(field.NewPath("status", "conditions"), "x", "refused")})
	for _, c := range []struct {
		name   string
		writes func(w *consistency.Writes)
		cached *lodiav1alpha1.ControlPlane
		want   string
	}{
		{"no record", func(*consistency.Writes) {}, at("10"), "live"},
		{"a record of a predecessor of the name", func(w *consistency.Writes) { w.Wrote(ofAnother(at("11")), nil) }, at("11"), "live"},
		{"a write that the cache holds", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, at("11"), "cached"},
		{"a write that the cache holds with a later one", func(w *consistency.Writes) { w.Wrote(at("10"), nil) }, at("11"), "cached"},
		{"a write that the cache is behind", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, at("10"), "none"},
		{"a locked write that conflicted on the cached version", func(w *consistency.Writes) { w.Wrote(at("11"), conflict) }, at("11"), "none"},
		{"a locked write that conflicted on an earlier version", func(w *consistency.Writes) { w.Wrote(at("11"), conflict) }, at("12"), "cached"},
		{"an unlocked write that conflicted", func(w *consistency.Writes) { w.Wrote(at("11"), nil); w.Wrote(at(""), conflict) }, at("11"), "cached"},
		{"a refused write", func(w *consistency.Writes) { w.Wrote(at("11"), nil); w.Wrote(at(""), invalid) }, at("11"), "cached"},
		{"a write that the API server failed", func(w *consistency.Writes) {
			w.Wrote(at("11"), nil)
			w.Wrote(at(""), apierrors.NewServiceUnavailable("etcdserver: request timed out"))
		}, at("11"), "live"},
		{"a write whose answer is lost", func(w *consistency.Writes) { w.Wrote(at("11"), nil); w.Wrote(at(""), context.DeadlineExceeded) }, at("11"), "live"},
		{"a name that the cache no longer held", func(w *consistency.Writes) {
			w.Wrote(at("11"), nil)
			w.Forget(types.NamespacedName{Namespace: "team-a", Name: "dev"})
		}, at("11"), "live"},
		{"an object being deleted", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, deleting(at("11")), "live"},
		{"a cached version that does not parse", func(w *consistency.Writes) { w.Wrote(at("11"), nil) }, at("x11"), "live"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &server{stored: at("12")}
			w := &consistency.Writes{}
			c.writes(w)
			got, err := w.Copy(t.Context(), s, c.cached)
			if err != nil {
				t.Fatal(err)
			}
			switch c.want {
			case "live":
				if s.reads != 1 || got == nil || got.ResourceVersion != "12" {
					t.Errorf("%d reads gave %+v, want one read of the API server's copy at 12", s.reads, got)
				}
			case "cached":
				if s.reads != 0 || got != c.cached {
					t.Errorf("%d reads gave %+v, want the cached copy and no read", s.reads, got)
				}
			default:
				if s.reads != 0 || got != nil {
					t.Errorf("%d reads gave %+v, want no copy and no read", s.reads, got)
				}
			}
		})
	}
}

func TestALiveCopyIsRecorded(t *testing.T) {
	s := &server{stored: at("12")}
	w := &consistency.Writes{}
	if _, err := w.Copy(t.Context(), s, at("10")); err != nil {
		t.Fatal(err)
	}
	if got, err := w.Copy(t.Context(), s, at("11")); err != nil || got != nil {
		t.Errorf("a cached copy older than the live one gave %+v, %v, want none", got, err)
	}
	cached := at("12")
	if got, err := w.Copy(t.Context(), s, cached); err != nil || got != cached {
		t.Errorf("a cached copy at the live one gave %+v, %v, want the cached copy", got, err)
	}
	if s.reads != 1 {
		t.Errorf("%d reads, want the first alone", s.reads)
	}
}

func TestACopyOfANameThatAnotherUIDHoldsFails(t *testing.T) {
	w := &consistency.Writes{}
	if got, err := w.Copy(t.Context(), &server{stored: ofAnother(at("12"))}, at("10")); err == nil || got != nil {
		t.Errorf("a copy of a predecessor whose name has a successor gave %+v, %v, want an error", got, err)
	}
}

func TestACopyOfANameTheAPIServerNoLongerHasFails(t *testing.T) {
	w := &consistency.Writes{}
	if got, err := w.Copy(t.Context(), &server{}, at("10")); !apierrors.IsNotFound(err) || got != nil {
		t.Errorf("a copy of a deleted ControlPlane gave %+v, %v, want NotFound", got, err)
	}
}
