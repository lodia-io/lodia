// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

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
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/statuswrite"
)

const patchTakes = time.Second

func releasing(t *testing.T) (r *Decider, cp *lodiav1alpha1.ControlPlane, pass func() error) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	f := held()
	f.cp.UID = uuid.NewUUID()
	server := fake.NewClientBuilder().WithScheme(scheme).WithObjects(f.cp).WithStatusSubresource(f.cp).WithInterceptorFuncs(interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			time.Sleep(patchTakes)
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}).Build()
	r = &Decider{Client: server, Reader: server, Clock: clocktesting.NewFakePassiveClock(present), Revision: revisionB, MaxConcurrentRollouts: 1, Settling: settling}
	cp = atServer(t, r, f.cp)
	return r, cp, func() error {
		_, _, err := r.Write(t.Context(), cp, f.rollouts, func(*lodiav1alpha1.ControlPlane) {}, nil)
		return err
	}
}

func atServer(t *testing.T, r *Decider, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func TestAGrantGoesByWhatAnotherControllerWritesWhileThePassWaits(t *testing.T) {
	for name, meet := range map[string]func(t *testing.T, r *Decider, pass, other func()){
		"for its turn": func(_ *testing.T, _ *Decider, pass, other func()) {
			var writers sync.WaitGroup
			writers.Go(other)
			synctest.Wait()
			pass()
			writers.Wait()
		},
		"for the fence": func(t *testing.T, r *Decider, pass, other func()) {
			if err := r.slots.Acquire(t.Context()); err != nil {
				t.Fatal(err)
			}
			var writers sync.WaitGroup
			writers.Go(pass)
			synctest.Wait()
			other()
			r.slots.Release()
			writers.Wait()
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, cp, pass := releasing(t)
				meet(t, r, func() {
					if err := pass(); err != nil {
						t.Errorf("the pass returned %v", err)
					}
				}, func() {
					start := time.Now()
					if _, err := statuswrite.Write(t.Context(), statuswrite.Writer{Client: r.Client, Manager: "lodia/health"}, cp, func(next *lodiav1alpha1.ControlPlane) {
						meta.SetStatusCondition(&next.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionControllersLeading, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonSchedulerNotLeading, ObservedGeneration: next.Generation})
					}); err != nil {
						t.Errorf("the other controller's write returned %v", err)
					}
					if took := time.Since(start); took != patchTakes {
						t.Errorf("the other controller's write took %s, want the %s of its own patch", took, patchTakes)
					}
				})
				after := atServer(t, r, cp)
				ready := meta.FindStatusCondition(after.Status.Conditions, lodiav1alpha1.ConditionReady)
				if ready.Status != metav1.ConditionFalse || ready.Reason != lodiav1alpha1.ReasonSchedulerNotLeading || revisionOf(after) != revisionA || slotOf(after) != nil {
					t.Errorf("the pass left target %+v, maintenance %+v and Ready %+v, want no grant and Ready False, since the scheduler does not lead", after.Status.Target, after.Status.Maintenance, ready)
				}
			})
		})
	}
}

func TestAPassGivesTheSecondCountUpAndWritesThatItsChangeWaits(t *testing.T) {
	for name, hangs := range map[string]func(t *testing.T, r *Decider){
		"behind a fence that nobody gives back": func(t *testing.T, r *Decider) {
			if err := r.slots.Acquire(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		"in a live read of the fleet, after a grant without an answer, that gets none either": func(t *testing.T, r *Decider) {
			_ = r.slots.Wrote(t.Context(), r.Client, nil, errors.New("no answer"))
			r.Reader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
					<-ctx.Done()
					return ctx.Err()
				},
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, cp, pass := releasing(t)
				hangs(t, r)
				start := time.Now()
				err := pass()
				if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took != countWithin+patchTakes {
					t.Errorf("the pass returned %v after %s, want its deadline after %s and one patch", err, took, countWithin)
				}
				after := atServer(t, r, cp)
				progressing := meta.FindStatusCondition(after.Status.Conditions, lodiav1alpha1.ConditionProgressing)
				if progressing.Reason != lodiav1alpha1.ReasonFleetLimit || revisionOf(after) != revisionA || scheduledOf(after) == nil {
					t.Errorf("the pass left target %+v and Progressing %+v, want the release in the queue for a slot", after.Status.Target, progressing)
				}
			})
		})
	}
}
