// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package statuswrite

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

type patching func(ctx context.Context, send func() error) error

func serving(t *testing.T, patch patching, names ...string) (client.WithWatch, []*lodiav1alpha1.ControlPlane) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	server := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&lodiav1alpha1.ControlPlane{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				return patch(ctx, func() error { return c.SubResource(subResource).Patch(ctx, obj, p, opts...) })
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
				return patch(ctx, func() error { return c.Patch(ctx, obj, p, opts...) })
			},
		}).Build()
	objects := make([]*lodiav1alpha1.ControlPlane, len(names))
	for i, name := range names {
		objects[i] = &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: name, UID: uuid.NewUUID()}}
		if err := server.Create(t.Context(), objects[i]); err != nil {
			t.Fatal(err)
		}
	}
	return server, objects
}

func reporting(conditionType string) func(*lodiav1alpha1.ControlPlane) {
	return func(next *lodiav1alpha1.ControlPlane) {
		meta.SetStatusCondition(&next.Status.Conditions, metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady})
	}
}

func nobodyWrites(t *testing.T) {
	t.Helper()
	if len(writing.lines) != 0 {
		t.Errorf("%d objects still have a line after their last write", len(writing.lines))
	}
}

func TestTheWritersOfOneObjectTakeTurnsAndThoseOfAnotherDoNotWaitForThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		patches := map[error]int{}
		server, objects := serving(t, func(_ context.Context, send func() error) error {
			time.Sleep(time.Second)
			err := send()
			mu.Lock()
			defer mu.Unlock()
			patches[err]++
			return err
		}, "dev", "other")
		cache := interceptor.NewClient(server, interceptor.Funcs{Get: func(_ context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			for _, first := range objects {
				if client.ObjectKeyFromObject(first) == key {
					first.DeepCopyInto(obj.(*lodiav1alpha1.ControlPlane))
				}
			}
			return nil
		}})
		w := Writer{Client: cache, Manager: "lodia/test"}
		wanted := []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ConditionAccessReady}
		start := time.Now()
		var writers sync.WaitGroup
		for _, conditionType := range wanted {
			writers.Go(func() {
				if _, err := Write(t.Context(), w, objects[0], reporting(conditionType)); err != nil {
					t.Errorf("the write of %s returned %v", conditionType, err)
				}
			})
		}
		writers.Go(func() {
			if _, err := Finalizers(t.Context(), w, objects[0], func(next *lodiav1alpha1.ControlPlane) {
				controllerutil.AddFinalizer(next, lodiav1alpha1.DatastoreFinalizer)
			}); err != nil {
				t.Errorf("the write of the finalizer returned %v", err)
			}
		})
		synctest.Wait()
		if _, err := Write(t.Context(), w, objects[1], reporting(lodiav1alpha1.ConditionAccessReady)); err != nil {
			t.Error(err)
		}
		if took := time.Since(start); took != time.Second {
			t.Errorf("the write of another object took %s, want the one second of its own patch", took)
		}
		writers.Wait()
		if len(patches) != 1 || patches[nil] != len(wanted)+2 {
			t.Errorf("the patches ended with %v, want one for each write and none refused", patches)
		}
		got := &lodiav1alpha1.ControlPlane{}
		if err := server.Get(t.Context(), client.ObjectKeyFromObject(objects[0]), got); err != nil {
			t.Fatal(err)
		}
		for _, conditionType := range wanted {
			if !meta.IsStatusConditionTrue(got.Status.Conditions, conditionType) {
				t.Errorf("%s is lost: the status holds %+v", conditionType, got.Status.Conditions)
			}
		}
		if !controllerutil.ContainsFinalizer(got, lodiav1alpha1.DatastoreFinalizer) {
			t.Errorf("the finalizer is lost: the object holds %v", got.Finalizers)
		}
		nobodyWrites(t)
	})
}

func TestAWriterBehindOneThatHangsGoesOnWithoutItsTurn(t *testing.T) {
	for _, c := range []struct {
		name             string
		cancelled, after time.Duration
		patches          int
		err              error
	}{
		{"after ten seconds, and then has ten of its own", time.Hour, 10 * time.Second, 1, nil},
		{"once its pass is cancelled, and writes nothing", 2 * time.Second, 2 * time.Second, 0, context.Canceled},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hangs := true
				patches := 0
				server, objects := serving(t, func(ctx context.Context, send func() error) error {
					if hangs {
						hangs = false
						time.Sleep(time.Minute)
						return ctx.Err()
					}
					patches++
					if deadline, _ := ctx.Deadline(); time.Until(deadline) != 10*time.Second {
						t.Errorf("the write behind it has %s, want ten seconds of its own", time.Until(deadline))
					}
					return send()
				}, "dev")
				w := Writer{Client: server, Manager: "lodia/test"}
				var first sync.WaitGroup
				first.Go(func() {
					if _, err := Write(t.Context(), w, objects[0], reporting(lodiav1alpha1.ConditionAPIServerReady)); !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("the write that hangs returned %v, want its deadline", err)
					}
				})
				synctest.Wait()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				time.AfterFunc(c.cancelled, cancel)
				start := time.Now()
				_, err := Write(ctx, w, objects[0], reporting(lodiav1alpha1.ConditionAccessReady))
				if took := time.Since(start); !errors.Is(err, c.err) || took != c.after || patches != c.patches {
					t.Errorf("it sent %d patches and returned %v after %s, want %d and %v after %s", patches, err, took, c.patches, c.err, c.after)
				}
				first.Wait()
				nobodyWrites(t)
			})
		})
	}
}
