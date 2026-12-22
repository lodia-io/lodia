// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package consistency has a pass begin only once the manager's cache holds what its controller has written and read live
// (docs/decisions/a-pass-starts-from-the-cache.md).
// It also ends a pass whose write another one came before (docs/decisions/independent-controllers.md).
package consistency

import (
	"context"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Stale is Cluster API's requeue of a pass whose cache is behind its own last write
// (https://github.com/kubernetes-sigs/cluster-api/blob/14c7c320f8c7264424a4761f28525a7a4907e29e/util/controller/controller.go#L38).
const Stale = 100 * time.Millisecond

// Live reads cp from the API server, and fails while the cache still holds a deleted predecessor of its name.
// reader must not be a cache.
func Live(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*lodiav1alpha1.ControlPlane, error) {
	current := &lodiav1alpha1.ControlPlane{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(cp), current); err != nil {
		return nil, err
	}
	if current.UID != cp.UID {
		return nil, fmt.Errorf("ControlPlane %s/%s has UID %s, not %s", cp.Namespace, cp.Name, current.UID, cp.UID)
	}
	return current, nil
}

type conflict struct{ error }

func (c conflict) Unwrap() error {
	return c.error
}

// Locked marks the conflict of a write that was locked on the copy which decided it: another write came before.
// That is no failure, as ComeBack says, while the conflict of a server-side apply over a field is one.
func Locked(err error) error {
	if apierrors.IsConflict(err) {
		return conflict{err}
	}
	return err
}

// ComeBack is called by every Reconcile that writes under a lock.
// A pass that only conflicted ends without an error, and comes back to decide again from a newer copy.
// Beside another error the conflict is left out.
func ComeBack(result *ctrl.Result, err *error) {
	if _, ok := errors.AsType[conflict](*err); !ok {
		return
	}
	if *err = without(*err); *err == nil {
		*result = ctrl.Result{RequeueAfter: Stale}
	}
}

// without is err but for the conflicts in it.
func without(err error) error {
	if _, ok := errors.AsType[conflict](err); !ok {
		return err
	}
	joined, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err)
	if !ok {
		return nil
	}
	var others []error
	for _, each := range joined.Unwrap() {
		others = append(others, without(each))
	}
	return errors.Join(others...)
}
