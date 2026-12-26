// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package consistency has a pass begin only once the manager's cache holds what its controller has written and read live
// (docs/decisions/a-pass-starts-from-the-cache.md).
// It also ends a pass whose write another one came before (docs/decisions/independent-controllers.md).
package consistency

import (
	"errors"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"

	"go.lodia.io/lodia/internal/apistatus"
)

// Stale is Cluster API's requeue of a pass whose cache is behind its own last write
// (https://github.com/kubernetes-sigs/cluster-api/blob/14c7c320f8c7264424a4761f28525a7a4907e29e/util/controller/controller.go#L38).
const Stale = 100 * time.Millisecond

// BackOff brings a pass that failed back after a second, doubling to a minute.
// By controller-runtime's own, from 5 ms to 1,000 s, a tenant could wait a quarter of an hour after what failed its passes is over
// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/controller/controller.go#L270-L273).
// It counts the failures of each request, so every controller has one of its own.
func BackOff() workqueue.TypedRateLimiter[ctrl.Request] {
	return workqueue.NewTypedItemExponentialFailureRateLimiter[ctrl.Request](time.Second, time.Minute)
}

type conflict struct{ error }

func (c conflict) Unwrap() error {
	return c.error
}

// Locked marks the conflict of a write under a lock: another write came before.
// That is no failure, as ComeBack says, while the conflict of a server-side apply over a field is one.
func Locked(err error) error {
	if Overtaken(err) {
		return conflict{err}
	}
	return err
}

// Overtaken says whether err ended a write under a lock because another write came before.
// A webhook may deny one with the code of a conflict, and no newer copy mends that.
func Overtaken(err error) bool {
	return apierrors.IsConflict(err) && !apistatus.Refused(err)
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

// Soonest is the least of the times to come back, of which 0 is none.
func Soonest(each ...time.Duration) time.Duration {
	var least time.Duration
	for _, d := range each {
		if d > 0 && (least == 0 || d < least) {
			least = d
		}
	}
	return least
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
