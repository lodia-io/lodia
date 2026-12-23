// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/lifecycle"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/versions"
)

func fleetTenant(t *testing.T, namespace string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	if err := quiet.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: namespace},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.37.1",
			Endpoint:   lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := quiet.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(quiet.Delete(context.Background(), cp)); err != nil {
			t.Error(err)
		}
	})
	reportsOf(t, cp, otherRevision)
	seedLifecycle(t, cp, otherRevision, lodiav1alpha1.ReasonIdle, nil)
	return cp
}

func reportsOf(t *testing.T, cp *lodiav1alpha1.ControlPlane, revision string) {
	t.Helper()
	components := map[string]any{}
	for _, key := range []string{"apiServer", "controllerManager", "scheduler"} {
		components[key] = map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1), "updatedReplicas": int64(1), "version": "v1.37.1"}
	}
	applyQuiet(t, cp, "test/seed", map[string]any{
		"components": components,
		"addons":     map[string]any{"version": "v1.37.1", "operatorRevision": revision},
		"datastore": map[string]any{
			"desiredReplicas": int64(1), "readyReplicas": int64(1), "updatedReplicas": int64(1),
		},
		"conditions": quietConditions(getQuiet(t, cp)),
		"nodes":      map[string]any{"total": int64(0), "ready": int64(0)},
	})
}

func seedLifecycle(t *testing.T, cp *lodiav1alpha1.ControlPlane, granted, reason string, scheduleTime *time.Time) {
	t.Helper()
	seedStatus(t, cp, granted, reason, scheduleTime, nil, reason == lodiav1alpha1.ReasonMaintaining || reason == lodiav1alpha1.ReasonMaintenanceFailed)
}

func seedStatus(t *testing.T, cp *lodiav1alpha1.ControlPlane, granted, reason string, scheduleTime, settlingStartTime *time.Time, slot bool) {
	t.Helper()
	generation := getQuiet(t, cp).Generation
	status := "False"
	if reason == lodiav1alpha1.ReasonMaintaining {
		status = "True"
	}
	condition := func(conditionType, status, reason string) map[string]any {
		return map[string]any{"type": conditionType, "status": status, "reason": reason, "message": "seeded", "observedGeneration": generation, "lastTransitionTime": startedAt.Format(time.RFC3339)}
	}
	target := map[string]any{"version": "v1.37.1", "operatorRevision": granted}
	if scheduleTime != nil {
		target["scheduleTime"] = scheduleTime.Format(time.RFC3339)
	}
	fields := map[string]any{
		"observedGeneration": generation,
		"target":             target,
		"conditions":         []any{condition(lodiav1alpha1.ConditionProgressing, status, reason), condition(lodiav1alpha1.ConditionReady, "True", lodiav1alpha1.ReasonReady)},
	}
	maintenance := map[string]any{}
	if settlingStartTime != nil {
		maintenance["settlingStartTime"] = settlingStartTime.Format(time.RFC3339)
	}
	if slot {
		maintenance["slotAcquireTime"] = startedAt.Format(time.RFC3339)
	}
	if len(maintenance) > 0 {
		fields["maintenance"] = maintenance
	}
	applyQuiet(t, cp, contract.BuilderFieldManager, fields)
}

func deciding(c client.Client, reader client.Reader, now time.Time, limit int) *buildertest.Decisions {
	return &buildertest.Decisions{Decider: &lifecycle.Decider{
		Client: c, Reader: reader, Clock: clocktesting.NewFakePassiveClock(now),
		Revision: runningRevision, MaxConcurrentRollouts: limit, Settling: settlingTime,
	}, Rollouts: buildertest.Standing}
}

func passOf(ctx context.Context, r reconcile.Reconciler, cp *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
	return r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
}

func mustPass(t *testing.T, r reconcile.Reconciler, cp *lodiav1alpha1.ControlPlane) ctrl.Result {
	t.Helper()
	result, err := passOf(t.Context(), r, cp)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func expectMaintenance(t *testing.T, cp *lodiav1alpha1.ControlPlane, reason, revision string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	fresh := getQuiet(t, cp)
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionProgressing)
	if c == nil || c.Reason != reason || revisionOn(fresh) != revision {
		t.Fatalf("%s: Progressing is %+v with revision %q, want %s with %q", cp.Namespace, c, revisionOn(fresh), reason, revision)
	}
	if slot := slotOn(fresh) != nil; slot != (reason == lodiav1alpha1.ReasonMaintaining || reason == lodiav1alpha1.ReasonMaintenanceFailed) {
		t.Fatalf("%s: %s with maintenance.slotAcquireTime %v", cp.Namespace, reason, slotOn(fresh))
	}
	return fresh
}

func slotOn(cp *lodiav1alpha1.ControlPlane) *metav1.Time {
	if cp.Status.Maintenance == nil {
		return nil
	}
	return cp.Status.Maintenance.SlotAcquireTime
}

func cacheShowing(change func(*lodiav1alpha1.ControlPlane)) client.WithWatch {
	return interceptor.NewClient(quiet, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if cps, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
				for i := range cps.Items {
					change(&cps.Items[i])
				}
			}
			return nil
		},
	})
}

func listCounting(lists *int) client.WithWatch {
	return interceptor.NewClient(quiet, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			*lists++
			return c.List(ctx, list, opts...)
		},
	})
}

var errNoAnswer = errors.New("injected: the API server did not answer")

func grantUnanswered(t *testing.T, r *buildertest.Decisions, cp *lodiav1alpha1.ControlPlane, lands bool) {
	t.Helper()
	c := r.Client
	defer func() { r.Client = c }()
	r.Client = interceptor.NewClient(quiet, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if lands {
				if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
			}
			return errNoAnswer
		},
	})
	if _, err := passOf(t.Context(), r, cp); !errors.Is(err, errNoAnswer) {
		t.Fatalf("%s: a grant without an answer returned %v, want %v", cp.Namespace, err, errNoAnswer)
	}
}

func idle(namespace string) func(*lodiav1alpha1.ControlPlane) {
	return func(cp *lodiav1alpha1.ControlPlane) {
		if cp.Namespace == namespace {
			meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionProgressing, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonIdle})
			cp.Status.Target.ScheduleTime, cp.Status.Maintenance = nil, nil
		}
	}
}

func TestASlotIsCountedFromTheCacheThenFromTheAPIServerWhereTheCacheMayLackAGrant(t *testing.T) {
	x, y, z := fleetTenant(t, "slot-x"), fleetTenant(t, "slot-y"), fleetTenant(t, "slot-z")
	lists := 0
	r := deciding(quiet, listCounting(&lists), later, 1)
	grantUnanswered(t, r, x, true)
	expectMaintenance(t, x, lodiav1alpha1.ReasonMaintaining, runningRevision)
	if result := mustPass(t, r, y); result.RequeueAfter != 30*time.Second {
		t.Errorf("a tenant waiting for a slot is looked at again after %s, want 30s", result.RequeueAfter)
	}
	expectMaintenance(t, y, lodiav1alpha1.ReasonFleetLimit, otherRevision)
	if lists != 0 {
		t.Errorf("the first grant and a pass the cache counts out of a slot listed the fleet %d times without the cache, want none", lists)
	}

	written := 0
	r.Client = interceptor.NewClient(cacheShowing(func(cp *lodiav1alpha1.ControlPlane) { idle(x.Namespace)(cp); idle(y.Namespace)(cp) }), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			written++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	mustPass(t, r, z)
	if fresh := expectMaintenance(t, z, lodiav1alpha1.ReasonFleetLimit, otherRevision); fresh.Status.Target.ScheduleTime == nil {
		t.Error("the refused grant left no scheduleTime")
	}
	if lists != 1 || written != 1 {
		t.Errorf("a grant from a cache that has not seen the slot taken listed the fleet without the cache %d times and wrote %d times, want once each, the refusal", lists, written)
	}

	seedLifecycle(t, x, runningRevision, lodiav1alpha1.ReasonIdle, nil)
	if result := mustPass(t, deciding(cacheShowing(func(cp *lodiav1alpha1.ControlPlane) {
		if cp.Namespace == x.Namespace {
			meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: lodiav1alpha1.ConditionProgressing, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonMaintaining})
			cp.Status.Maintenance = &lodiav1alpha1.MaintenanceStatus{SlotAcquireTime: &metav1.Time{Time: startedAt}}
		}
	}), quiet, later, 1), y); result.RequeueAfter != 30*time.Second {
		t.Errorf("an over-count is looked at again after %s, want 30s", result.RequeueAfter)
	}
	expectMaintenance(t, y, lodiav1alpha1.ReasonFleetLimit, otherRevision)
	mustPass(t, deciding(quiet, quiet, later, 1), y)
	expectMaintenance(t, y, lodiav1alpha1.ReasonMaintaining, runningRevision)
}

// TestATenantNotPausedInItsSpecCountsTheFleetsSlots waits for a slot the fleet holds when its spec says paused: false.
func TestATenantNotPausedInItsSpecCountsTheFleetsSlots(t *testing.T) {
	x, y := fleetTenant(t, "unpaused-x"), fleetTenant(t, "unpaused-y")
	mustPass(t, deciding(quiet, quiet, later, 1), x)
	expectMaintenance(t, x, lodiav1alpha1.ReasonMaintaining, runningRevision)
	fresh := getQuiet(t, y)
	fresh.Spec.Paused = new(false)
	if err := quiet.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	reportsOf(t, y, otherRevision)
	seedLifecycle(t, y, otherRevision, lodiav1alpha1.ReasonIdle, nil)
	mustPass(t, deciding(quiet, quiet, later, 1), y)
	expectMaintenance(t, y, lodiav1alpha1.ReasonFleetLimit, otherRevision)
}

func TestTwoTenantsRacingForTheLastSlotGetOne(t *testing.T) {
	a, b := fleetTenant(t, "race-a"), fleetTenant(t, "race-b")
	before := &lodiav1alpha1.ControlPlaneList{}
	if err := quiet.List(t.Context(), before); err != nil {
		t.Fatal(err)
	}
	frozen := interceptor.NewClient(quiet, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				for i := range before.Items {
					if client.ObjectKeyFromObject(&before.Items[i]) == key {
						before.Items[i].DeepCopyInto(cp)
						return nil
					}
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if cps, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
				before.DeepCopyInto(cps)
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})
	writing := make(chan struct{})
	writer := interceptor.NewClient(frozen, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if obj.GetNamespace() == a.Namespace {
				close(writing)
				time.Sleep(200 * time.Millisecond)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	r := deciding(writer, quiet, later, 1)
	holder := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := passOf(ctx, r, a)
		holder <- err
	}()
	select {
	case <-writing:
	case <-time.After(30 * time.Second):
		select {
		case err := <-holder:
			t.Fatalf("the pass over %s returned %v, and has not come to the write of its status after 30s", a.Namespace, err)
		default:
			t.Fatalf("the pass over %s has not come to the write of its status after 30s", a.Namespace)
		}
	}
	if _, err := passOf(t.Context(), r, b); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-holder:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("the pass over %s has not returned 30s after that over %s", a.Namespace, b.Namespace)
	}
	expectMaintenance(t, a, lodiav1alpha1.ReasonMaintaining, runningRevision)
	expectMaintenance(t, b, lodiav1alpha1.ReasonFleetLimit, otherRevision)
}

func TestARestartedOperatorReadsTheSlotWhateverProgressingSays(t *testing.T) {
	x, y := fleetTenant(t, "restart-zone-x"), fleetTenant(t, "restart-zone-y")
	fresh := getQuiet(t, x)
	fresh.Spec.Maintenance = &lodiav1alpha1.Maintenance{TimeWindow: lodiav1alpha1.MaintenanceWindow{Begin: "20:00", End: "21:00", TimeZone: "Mars/Olympus_Mons"}}
	if err := quiet.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	reportsOf(t, x, runningRevision)
	settling := later.Add(-10 * time.Second)
	seedStatus(t, x, runningRevision, lodiav1alpha1.ReasonTimeZoneUnsupported, nil, &settling, true)

	mustPass(t, deciding(quiet, quiet, later, 1), y)
	expectMaintenance(t, y, lodiav1alpha1.ReasonFleetLimit, otherRevision)
	mustPass(t, deciding(quiet, quiet, later, 1), x)
	if fresh := getQuiet(t, x); slotOn(fresh) == nil || !slotOn(fresh).Time.Equal(startedAt) || fresh.Status.Maintenance.SettlingStartTime == nil || !fresh.Status.Maintenance.SettlingStartTime.Time.Equal(settling) {
		t.Errorf("a restarted operator left maintenance %+v, want the slot and settlingStartTime kept", fresh.Status.Maintenance)
	}

	end := later.Add(settlingTime)
	mustPass(t, deciding(quiet, quiet, end, 1), x)
	if fresh := getQuiet(t, x); fresh.Status.Maintenance != nil {
		t.Errorf("maintenance is %+v once the change settled, want it absent", fresh.Status.Maintenance)
	}
	mustPass(t, deciding(quiet, quiet, end, 1), y)
	expectMaintenance(t, y, lodiav1alpha1.ReasonMaintaining, runningRevision)
}

func recovered(run func() error) (err error) {
	defer func() {
		if caught, ok := recover().(error); ok {
			err = caught
		}
	}()
	return run()
}

func TestASlotPassThatCannotFinishTakesNoSlotAndFreesTheFence(t *testing.T) {
	injected := errors.New("injected")
	cp := fleetTenant(t, "edges")
	spent := func() (context.Context, context.CancelFunc) {
		return context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	}
	whole := func() (context.Context, context.CancelFunc) { return context.WithCancel(t.Context()) }
	for _, broken := range []struct {
		name   string
		ctx    func() (context.Context, context.CancelFunc)
		writer client.Client
		reader client.Reader
		err    error
		reason string
	}{
		{"a deadline that is spent", spent, synced(quiet), quiet, context.DeadlineExceeded, lodiav1alpha1.ReasonFleetLimit},
		{"a recount that fails", whole, synced(quiet), interceptor.NewClient(quiet, interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return injected
			},
		}), injected, lodiav1alpha1.ReasonFleetLimit},
		{"a recount that panics", whole, synced(quiet), interceptor.NewClient(quiet, interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				panic(injected)
			},
		}), injected, lodiav1alpha1.ReasonIdle},
		{"a count that panics in the turn of the write", whole, interceptor.NewClient(synced(quiet), interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				panic(injected)
			},
		}), quiet, injected, lodiav1alpha1.ReasonIdle},
		{"a write that fails", whole, interceptor.NewClient(synced(quiet), interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
				return injected
			},
		}), quiet, injected, lodiav1alpha1.ReasonIdle},
	} {
		r := deciding(broken.writer, broken.reader, later, 1)
		grantUnanswered(t, r, cp, false)
		ctx, cancel := broken.ctx()
		if err := recovered(func() error { _, err := passOf(ctx, r, cp); return err }); !errors.Is(err, broken.err) {
			t.Errorf("%s: the pass returned %v, want %v", broken.name, err, broken.err)
		}
		cancel()
		expectMaintenance(t, cp, broken.reason, otherRevision)
		r.Client, r.Reader = quiet, quiet
		ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
		if _, err := passOf(ctx, r, cp); err != nil {
			t.Errorf("%s: the next pass returned %v: the fence or the turn was not released", broken.name, err)
		}
		cancel()
		expectMaintenance(t, cp, lodiav1alpha1.ReasonMaintaining, runningRevision)
		seedLifecycle(t, cp, otherRevision, lodiav1alpha1.ReasonIdle, nil)
	}
}

func TestGrantsThatTheCacheShowsReadNoFleetFromTheAPIServerNotEvenTheFirst(t *testing.T) {
	var tenants []*lodiav1alpha1.ControlPlane
	for i := range 5 {
		tenants = append(tenants, fleetTenant(t, fmt.Sprintf("cost-%d", i)))
	}
	lists := 0
	r := deciding(quiet, listCounting(&lists), later, 4)
	for _, cp := range tenants[:4] {
		mustPass(t, r, cp)
		expectMaintenance(t, cp, lodiav1alpha1.ReasonMaintaining, runningRevision)
	}
	mustPass(t, r, tenants[4])
	expectMaintenance(t, tenants[4], lodiav1alpha1.ReasonFleetLimit, otherRevision)
	if lists != 0 {
		t.Errorf("four grants and a refusal listed the fleet without the cache %d times, want none: it held the fleet from the start, and showed each grant", lists)
	}
}

func TestAGrantHoldsTheFenceUntilTheCacheShowsItSoTheNextCountsIt(t *testing.T) {
	x, y := fleetTenant(t, "lag-x"), fleetTenant(t, "lag-y")
	before := getQuiet(t, x)
	const lag = 300 * time.Millisecond
	var mu sync.Mutex
	var shownAt time.Time
	hidden := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return shownAt.IsZero() || time.Now().Before(shownAt)
	}
	granted := make(chan struct{})
	cache := interceptor.NewClient(quiet, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok && key.Namespace == x.Namespace && hidden() {
				before.DeepCopyInto(cp)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if cps, ok := list.(*lodiav1alpha1.ControlPlaneList); ok && hidden() {
				for i := range cps.Items {
					if cps.Items[i].Namespace == x.Namespace {
						before.DeepCopyInto(&cps.Items[i])
					}
				}
			}
			return nil
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			written := &lodiav1alpha1.ControlPlane{}
			if err := quiet.Get(ctx, client.ObjectKeyFromObject(x), written); err != nil {
				return err
			}
			if slotOn(written) != nil {
				mu.Lock()
				first := shownAt.IsZero()
				if first {
					shownAt = time.Now().Add(lag)
				}
				mu.Unlock()
				if first {
					close(granted)
				}
			}
			return nil
		},
	})
	lists := 0
	r := deciding(cache, listCounting(&lists), later, 1)
	type returned struct {
		after time.Duration
		err   error
	}
	held := make(chan returned, 1)
	go func() {
		start := time.Now()
		_, err := passOf(context.Background(), r, x)
		held <- returned{time.Since(start), err}
	}()
	select {
	case <-granted:
	case <-time.After(30 * time.Second):
		select {
		case pass := <-held:
			t.Fatalf("the pass over %s returned %v after %s, and no write of a status has given it a slot after 30s", x.Namespace, pass.err, pass.after)
		default:
			t.Fatalf("no write of a status has given %s a slot after 30s", x.Namespace)
		}
	}
	mustPass(t, r, y)
	select {
	case pass := <-held:
		if pass.err != nil {
			t.Error(pass.err)
		}
		if pass.after < lag {
			t.Errorf("the grant's pass returned after %s, before the cache showed the grant %s after the write", pass.after, lag)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("the grant's pass has not returned 30s after that over %s", y.Namespace)
	}
	expectMaintenance(t, x, lodiav1alpha1.ReasonMaintaining, runningRevision)
	expectMaintenance(t, y, lodiav1alpha1.ReasonFleetLimit, otherRevision)
	if lists != 0 {
		t.Errorf("the two passes listed the fleet without the cache %d times, want none: the second waited until it showed the grant", lists)
	}
}

func TestARecountOnAStaleCacheKeepsTheQueuePlace(t *testing.T) {
	x, z := fleetTenant(t, "recount-x"), fleetTenant(t, "recount-z")
	r := deciding(quiet, quiet, later, 1)
	grantUnanswered(t, r, x, true)
	waitingSince := later.Add(-time.Hour)
	seedLifecycle(t, z, otherRevision, lodiav1alpha1.ReasonFleetLimit, &waitingSince)
	stale := getQuiet(t, z)
	idle(z.Namespace)(stale)
	stale.ResourceVersion = earlier(t, stale)
	behind := true
	r.Client = interceptor.NewClient(cacheShowing(idle(x.Namespace)), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok && key.Namespace == z.Namespace && behind {
				stale.DeepCopyInto(cp)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if result := mustPass(t, r, z); result.RequeueAfter != consistency.Stale {
		t.Errorf("a pass on a cache behind the API server returned %+v, want a requeue after %s", result, consistency.Stale)
	}
	behind = false
	mustPass(t, r, z)
	if after := expectMaintenance(t, z, lodiav1alpha1.ReasonFleetLimit, otherRevision); !after.Status.Target.ScheduleTime.Time.Equal(waitingSince) {
		t.Errorf("a recount the API server refused left scheduleTime %v, want %s kept", after.Status.Target.ScheduleTime, waitingSince)
	}
}

func TestTheManagerTakesASlotAsItsUser(t *testing.T) {
	cp := ran(t, "v1.37.1")
	update(t, cp, func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.Maintenance = &lodiav1alpha1.Maintenance{AutoUpdate: &lodiav1alpha1.AutoUpdate{KubernetesVersion: new(true)}}
	})
	latest, _ := versions.Latest("1.37")
	testenv.Eventually(t, func() error {
		fresh := get(t, cp)
		c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionProgressing)
		if fresh.Status.Target.Version != latest || c == nil || c.Reason != lodiav1alpha1.ReasonMaintaining || slotOn(fresh) == nil {
			return fmt.Errorf("target %+v, Progressing %+v, maintenance %+v, want %s in a slot", fresh.Status.Target, c, fresh.Status.Maintenance, latest)
		}
		return nil
	})
}
