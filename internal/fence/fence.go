// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package fence lets a controller check a cached list before it writes, and still see every write that was made before its own under the same fence.
package fence

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/features"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	seenWithin = 10 * time.Second
	pollEvery  = 5 * time.Millisecond
)

// A Fence lets one check and its write run at a time, and Wrote waits for the cache to show the write.
// The cache applies the changes of a kind in the order of their resourceVersion (Ordered), so it then shows every earlier one as well, an earlier leader's too.
// Where it does not, the next check goes to the API server (Cached, Lost).
type Fence struct {
	once         sync.Once
	lock         *semaphore.Weighted
	cached, lost bool
}

// ByName has a fence for each name.
// The names are hashed to a fixed number of fences, since a map could not forget one whose write is lost.
// Two names on one fence wait for each other.
type ByName [1024]Fence

func (f *ByName) Of(name string) *Fence {
	h := fnv.New32a()
	_, _ = io.WriteString(h, name)
	return &f[h.Sum32()%uint32(len(f))]
}

// Ordered refuses gates under which client-go's informers may lose the order in which a watch delivers the changes of a kind.
// InOrderInformers is for the events of a watch, GA and locked on.
// AtomicFIFO is for the list that follows a watch which cannot be resumed, Beta, on by default and not locked
// (https://github.com/kubernetes/client-go/blob/v0.37.1/features/known_features.go#L112-L130, https://github.com/kubernetes/client-go/blob/v0.37.1/tools/cache/controller.go#L1063-L1094).
func Ordered(gates features.Gates) error {
	for _, gate := range []features.Feature{features.InOrderInformers, features.AtomicFIFO} {
		if !gates.Enabled(gate) {
			return fmt.Errorf("client-go's feature gate %s is off, so the cache may apply a kind's changes out of order and a route's write or a slot's grant could miss an earlier one: unset KUBE_FEATURE_%s", gate, gate)
		}
	}
	return nil
}

func (f *Fence) Acquire(ctx context.Context) error {
	f.once.Do(func() { f.lock = semaphore.NewWeighted(1) })
	return f.lock.Acquire(ctx, 1)
}

func (f *Fence) Release() {
	f.lock.Release(1)
}

// Cached says whether the cache showed the last write under the fence, and before a first one it says no.
// It is for a holder whose first pass may begin before the cache has what stood at the start.
func (f *Fence) Cached() bool {
	return f.cached
}

// Lost says whether the cache may lack what the last write under the fence left.
// It is enough where no pass begins before the cache holds what stood at the start (docs/decisions/a-pass-starts-from-the-cache.md).
func (f *Fence) Lost() bool {
	return f.lost
}

// Wrote takes the outcome of the holder's write: err, and the resourceVersion that it left in obj.
// It waits until cache holds that version or a later one, and returns err.
// A write that changed nothing leaves an old version, so only a holder that goes by Lost may pass one.
// Where two names share the fence, such a write of one also ends Lost for the other, whose write the cache may still lack.
func (f *Fence) Wrote(ctx context.Context, cache client.Reader, obj client.Object, err error) error {
	var status apierrors.APIStatus
	switch {
	// Refused, so nothing was written.
	case errors.As(err, &status) && status.Status().Code >= 400 && status.Status().Code < 500:
	// It may have been written all the same.
	case err != nil:
		f.cached, f.lost = false, true
	default:
		f.cached = holds(ctx, cache, obj) == nil
		f.lost = !f.cached
	}
	return err
}

func holds(ctx context.Context, cache client.Reader, obj client.Object) error {
	ctx, cancel := context.WithTimeout(ctx, seenWithin)
	defer cancel()
	key, want := client.ObjectKeyFromObject(obj), obj.GetResourceVersion()
	current := obj.DeepCopyObject().(client.Object)
	return wait.PollUntilContextCancel(ctx, pollEvery, true, func(ctx context.Context) (bool, error) {
		if err := cache.Get(ctx, key, current); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		order, err := resourceversion.CompareResourceVersion(current.GetResourceVersion(), want)
		return order >= 0, err
	})
}
