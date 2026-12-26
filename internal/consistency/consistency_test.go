// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package consistency_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"

	"go.lodia.io/lodia/internal/consistency"
)

var controlPlanes = schema.GroupResource{Group: "lodia.io", Resource: "controlplanes"}

func deniedAsAConflict() error {
	denied := apierrors.NewConflict(controlPlanes, "dev", nil)
	denied.ErrStatus.Message = `admission webhook "probe.lodia.io" denied the request: injected`
	return denied
}

func TestAPassThatOnlyConflictedComesBackWithoutAnErrorAndAnyOtherErrorStays(t *testing.T) {
	refused, gone := apierrors.NewConflict(controlPlanes, "dev", errors.New("the object has been modified")), apierrors.NewNotFound(controlPlanes, "dev")
	conflict := consistency.Locked(refused)
	if !apierrors.IsConflict(conflict) {
		t.Errorf("a marked conflict is %v to its caller", conflict)
	}
	denied := deniedAsAConflict()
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
		{"a webhook's denial with a conflict's code", consistency.Locked(denied), found, denied},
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
