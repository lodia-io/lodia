// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package consistency says whether a pass may decide from the cache's copy of its ControlPlane: once that holds the controller's own last write.
// It also ends a pass whose write another one came before (docs/decisions/independent-controllers.md).
package consistency

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Stale is Cluster API's requeue of a pass whose cache is behind its own last write
// (https://github.com/kubernetes-sigs/cluster-api/blob/14c7c320f8c7264424a4761f28525a7a4907e29e/util/controller/controller.go#L38).
const Stale = 100 * time.Millisecond

// Writes is one controller's record of the resourceVersion that its last write left in each ControlPlane.
type Writes struct {
	mu   sync.Mutex
	last map[types.NamespacedName]write
}

type write struct {
	uid     types.UID
	version string
	// past says that a write locked on version conflicted, so the object has changed since.
	past bool
}

// Usable says whether a pass may decide from cached: not while cached is older than the controller's last write.
// Without a record of cached's UID, as after a start, the record takes the live version, which may be the leader before's.
// While cached is being deleted or has no finalizer, it can vanish and its name pass to a successor unseen, so its UID is checked live.
// reader must not be a cache.
func (w *Writes) Usable(ctx context.Context, reader client.Reader, cached *lodiav1alpha1.ControlPlane) (bool, error) {
	key := client.ObjectKeyFromObject(cached)
	w.mu.Lock()
	last, ok := w.last[key]
	w.mu.Unlock()
	switch {
	case !ok || last.uid != cached.UID:
		current, err := Live(ctx, reader, cached)
		if err != nil {
			return false, err
		}
		last = write{uid: current.UID, version: current.ResourceVersion}
		w.set(key, last)
	case !cached.DeletionTimestamp.IsZero() || len(cached.Finalizers) == 0:
		if _, err := Live(ctx, reader, cached); err != nil {
			return false, err
		}
	}
	if order, err := resourceversion.CompareResourceVersion(cached.ResourceVersion, last.version); err == nil {
		return order > 0 || order == 0 && !last.past, nil
	}
	// As Kubernetes' own controllers do, so that a version that does not compare blocks no pass
	// (https://github.com/kubernetes/kubernetes/blob/v1.36.0/pkg/controller/util/consistency/consistency.go#L180-L184).
	return true, nil
}

// Wrote takes the outcome of the controller's locked write of obj: err, and the resourceVersion in obj, which the write left or was locked on.
func (w *Writes) Wrote(obj metav1.Object, err error) {
	key := types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}
	var status apierrors.APIStatus
	switch {
	case err == nil:
		w.set(key, write{uid: obj.GetUID(), version: obj.GetResourceVersion()})
	case apierrors.IsConflict(err):
		w.set(key, write{uid: obj.GetUID(), version: obj.GetResourceVersion(), past: true})
	// Refused, so nothing was written.
	case errors.As(err, &status) && status.Status().Code >= 400 && status.Status().Code < 500:
	// It may have been written all the same.
	default:
		w.Forget(key)
	}
}

// Forget is for a name that the cache no longer holds.
func (w *Writes) Forget(key types.NamespacedName) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.last, key)
}

func (w *Writes) set(key types.NamespacedName, last write) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.last == nil {
		w.last = map[types.NamespacedName]write{}
	}
	w.last[key] = last
}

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

// ComeBack is deferred by every Reconcile that writes under a lock.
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
