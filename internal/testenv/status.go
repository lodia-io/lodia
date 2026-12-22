// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/csaupgrade"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Overtaken is c with another write before each write of a status, so that every one conflicts.
func Overtaken(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		SubResourcePatch: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
			return apierrors.NewConflict(schema.GroupResource{Group: lodiav1alpha1.GroupVersion.Group}, obj.GetName(), errors.New("the object has been modified"))
		},
	})
}

// Adopt gives to manager's applies what its patches of the status own.
// So a test that plays a controller by an apply leaves nothing of what that controller wrote.
func Adopt(t *testing.T, c client.Client, cp *lodiav1alpha1.ControlPlane, manager string) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &lodiav1alpha1.ControlPlane{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(cp), current); err != nil {
			return err
		}
		patch, err := csaupgrade.UpgradeManagedFieldsPatch(current, sets.New(manager), manager, csaupgrade.Subresource("status"))
		if err != nil || patch == nil {
			return err
		}
		return c.Patch(t.Context(), current, client.RawPatch(types.JSONPatchType, patch))
	}); err != nil {
		t.Fatal(err)
	}
}
