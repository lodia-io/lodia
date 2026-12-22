// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/operator"
)

// Lagging is a cache's NewInformer under which every kind in the cache is always lag behind the API server.
func Lagging(lag time.Duration) newInformer {
	return informersOver(nil, func(w watch.Interface) watch.Interface { return delayed(w, lag) })
}

// Within is a cache's NewInformer under which the cache holds nothing of other namespaces.
// A cache that controller-runtime limits to namespaces has informers that do not say which version they have come to.
func Within(namespaces ...string) newInformer {
	within := func(obj runtime.Object) bool {
		o, err := meta.Accessor(obj)
		return err != nil || o.GetNamespace() == "" || slices.Contains(namespaces, o.GetNamespace())
	}
	return informersOver(within, func(w watch.Interface) watch.Interface {
		return watch.Filter(w, func(event watch.Event) (watch.Event, bool) {
			if !within(event.Object) {
				event.Type = watch.Bookmark
			}
			return event, true
		})
	})
}

type newInformer = func(toolscache.ListerWatcher, runtime.Object, time.Duration, toolscache.Indexers) toolscache.SharedIndexInformer

func informersOver(keep func(runtime.Object) bool, watched func(watch.Interface) watch.Interface) newInformer {
	return func(lw toolscache.ListerWatcher, obj runtime.Object, resync time.Duration, indexers toolscache.Indexers) toolscache.SharedIndexInformer {
		from := lw.(*toolscache.ListWatch)
		return toolscache.NewSharedIndexInformer(&toolscache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
				list, err := from.ListWithContextFunc(ctx, options)
				if err != nil || keep == nil {
					return list, err
				}
				items, err := meta.ExtractList(list)
				if err != nil {
					return nil, err
				}
				return list, meta.SetList(list, slices.DeleteFunc(items, func(o runtime.Object) bool { return !keep(o) }))
			},
			WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
				w, err := from.WatchFuncWithContext(ctx, options)
				if err != nil {
					return nil, err
				}
				return watched(w), nil
			},
		}, obj, resync, indexers)
	}
}

type delayedWatch struct {
	watch.Interface
	out  chan watch.Event
	stop chan struct{}
	once sync.Once
}

func delayed(w watch.Interface, lag time.Duration) watch.Interface {
	type stamped struct {
		event watch.Event
		due   time.Time
	}
	d := &delayedWatch{Interface: w, out: make(chan watch.Event), stop: make(chan struct{})}
	queue := make(chan stamped, 100_000)
	go func() {
		defer close(queue)
		for event := range w.ResultChan() {
			queue <- stamped{event, time.Now().Add(lag)}
		}
	}()
	go func() {
		defer close(d.out)
		for s := range queue {
			select {
			case <-time.After(time.Until(s.due)):
			case <-d.stop:
				return
			}
			select {
			case d.out <- s.event:
			case <-d.stop:
				return
			}
		}
	}()
	return d
}

func (d *delayedWatch) ResultChan() <-chan watch.Event { return d.out }

func (d *delayedWatch) Stop() {
	d.once.Do(func() { close(d.stop) })
	d.Interface.Stop()
}

// Behind is the record of a controller that has seen cp at a version which the cache lacks.
func Behind(t *testing.T, cp *lodiav1alpha1.ControlPlane) *consistency.Record {
	t.Helper()
	record := recordOver(t, empty{})
	key := client.ObjectKeyFromObject(cp)
	ctx, begins, err := record.Begin(t.Context(), key)
	if err != nil || !begins {
		t.Fatalf("the first pass begins: %t, %v", begins, err)
	}
	if err := record.Reader(empty{version: "2"}).Get(ctx, key, &lodiav1alpha1.ControlPlane{}); err != nil {
		t.Fatal(err)
	}
	return record
}

// Unlisted is the record of a controller whose first list of what stands fails with what answer returns.
func Unlisted(t *testing.T, answer func() error) *consistency.Record {
	t.Helper()
	return recordOver(t, empty{answer: answer})
}

func recordOver(t *testing.T, live client.Reader) *consistency.Record {
	t.Helper()
	informer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, &lodiav1alpha1.ControlPlane{}, 0, toolscache.Indexers{})
	informer.GetStore().Bookmark("1")
	seen, err := consistency.New(t.Context(), operator.Scheme(), one{informer: informer}, live, []consistency.Kind{{Object: &lodiav1alpha1.ControlPlane{}, Selector: labels.Everything()}})
	if err != nil {
		t.Fatal(err)
	}
	return seen.Record()
}

type one struct {
	cache.Informers
	informer toolscache.SharedIndexInformer
}

func (o one) GetInformer(context.Context, client.Object, ...cache.InformerGetOption) (cache.Informer, error) {
	return o.informer, nil
}

// empty lists nothing or fails by answer, and every object that it is asked for by name is at version.
type empty struct {
	version string
	answer  func() error
}

func (e empty) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	obj.SetResourceVersion(e.version)
	return nil
}

func (e empty) List(context.Context, client.ObjectList, ...client.ListOption) error {
	if e.answer == nil {
		return nil
	}
	return e.answer()
}
