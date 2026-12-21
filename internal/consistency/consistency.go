// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package consistency gives a pass the copy of its ControlPlane to decide from: the cache's, once that holds the controller's own last write
// (docs/decisions/independent-controllers.md).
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

// Copy returns the copy that a pass on cached decides from, or nil while cached is older than the controller's last write.
// Without a record of cached's UID, as after a start, and while cached is being deleted, it reads live.
// The leader before may have written since, and a deleted predecessor's name may have a successor.
// reader must not be a cache.
func (w *Writes) Copy(ctx context.Context, reader client.Reader, cached *lodiav1alpha1.ControlPlane) (*lodiav1alpha1.ControlPlane, error) {
	key := client.ObjectKeyFromObject(cached)
	w.mu.Lock()
	last, ok := w.last[key]
	w.mu.Unlock()
	if ok && last.uid == cached.UID && cached.DeletionTimestamp.IsZero() {
		// A version that does not compare is read live.
		if order, err := resourceversion.CompareResourceVersion(cached.ResourceVersion, last.version); err == nil {
			if order < 0 || order == 0 && last.past {
				return nil, nil
			}
			return cached, nil
		}
	}
	current, err := Live(ctx, reader, cached)
	if err != nil {
		return nil, err
	}
	w.set(key, write{uid: current.UID, version: current.ResourceVersion})
	return current, nil
}

// Wrote takes the outcome of the controller's write of obj: err, and the resourceVersion in obj, the one that the write left or the one that it was locked on.
func (w *Writes) Wrote(obj metav1.Object, err error) {
	key := types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}
	var status apierrors.APIStatus
	switch {
	case err == nil:
		w.set(key, write{uid: obj.GetUID(), version: obj.GetResourceVersion()})
	case apierrors.IsConflict(err) && obj.GetResourceVersion() != "":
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
