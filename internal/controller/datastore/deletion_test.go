// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/testenv"
)

const doomedCP = "doomed"

type doomed struct{ ns string }

func newDoomed(t *testing.T) *doomed {
	t.Helper()
	d := &doomed{ns: namespace(t)}
	leave(d.ns)
	class := fullClass(d.ns)
	class.Spec.Storage.ReclaimPolicy = "Delete"
	createClass(t, class)
	create(t, controlPlane(d.ns, doomedCP, d.ns))
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, d.reconciler(k8s), d.ns, doomedCP); err != nil {
			return err
		}
		if etcdOf(t, d) == nil {
			return errors.New("no StatefulSet yet")
		}
		return nil
	})
	return d
}

func (d *doomed) reconciler(c client.WithWatch) *controlplane.Reconciler {
	return operatorAt(c, revision)
}

func (d *doomed) delete(t *testing.T, opts ...client.DeleteOption) {
	t.Helper()
	if err := k8s.Delete(t.Context(), getControlPlane(t, d.ns, doomedCP), opts...); err != nil {
		t.Fatal(err)
	}
}

func (d *doomed) passUntilGone(t *testing.T, r *controlplane.Reconciler) {
	t.Helper()
	for range 10 {
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: doomedCP}, &lodiav1alpha1.ControlPlane{}); apierrors.IsNotFound(err) {
			return
		}
		if _, err := passOf(t, r, d.ns, doomedCP); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("ten passes did not finish the deletion")
}

func (d *doomed) deleting(t *testing.T) string {
	t.Helper()
	ready := meta.FindStatusCondition(getControlPlane(t, d.ns, doomedCP).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if ready == nil || ready.Reason != lodiav1alpha1.ReasonDeleting {
		t.Fatalf("DatastoreReady is %+v, want %s", ready, lodiav1alpha1.ReasonDeleting)
	}
	return ready.Message
}

func TestThePassThatDropsTheFinalizerWritesNoStatus(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	leave(ns)
	r := operatorAt(k8s, revision)
	waiting(t, ns, "last", r)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "last")); err != nil {
		t.Fatal(err)
	}
	statusWrites := 0
	r.Client = interceptor.NewClient(k8s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			statusWrites++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	buildertest.Drive(r)
	if result := mustPass(t, r, ns, "last"); result != (ctrl.Result{}) || statusWrites != 0 {
		t.Errorf("the pass that ends the deletion returned %+v after %d status writes, want no requeue and none", result, statusWrites)
	}
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "last"}, &lodiav1alpha1.ControlPlane{})); err != nil {
		t.Errorf("the ControlPlane is %v after the pass that ends its deletion", err)
	}
}

func TestAFinalizerPatchThatMeetsAnUnreadWriteIsTriedAgain(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	leave(ns)
	r := operatorAt(k8s, revision)
	waiting(t, ns, "interrupted", r)
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, "interrupted")); err != nil {
		t.Fatal(err)
	}
	written := false
	r.Client = interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok && !written {
				written = true
				if err := k8s.Patch(ctx, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "interrupted"}},
					client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.com/note":"between the read and the patch"}}}`))); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	buildertest.Drive(r)
	result, err := passOf(t, r, ns, "interrupted")
	if !written {
		t.Fatalf("the pass returned %+v, %v and never came to the finalizer's removal", result, err)
	}
	wantConflict(t, result, err)
	mustPass(t, r, ns, "interrupted")
	if err := gone(k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "interrupted"}, &lodiav1alpha1.ControlPlane{})); err != nil {
		t.Errorf("the ControlPlane is %v after the pass that follows the conflict", err)
	}
}

func etcdOf(t *testing.T, d *doomed) *appsv1.StatefulSet {
	t.Helper()
	etcd := &appsv1.StatefulSet{}
	switch err := k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: contract.EtcdName(doomedCP)}, etcd); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		t.Fatal(err)
	}
	return etcd
}

func TestTheClassIsReadLive(t *testing.T) {
	t.Parallel()
	d := newDoomed(t)
	editClass(t, d.ns, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Storage.ReclaimPolicy = "Retain" })
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if class, ok := obj.(*lodiav1alpha1.DatastoreClass); ok {
				class.Spec.Storage.ReclaimPolicy = "Delete"
			}
			return nil
		},
	})
	create(t, ownClaim(getControlPlane(t, d.ns, doomedCP), 0, d.ns))
	d.delete(t)
	d.passUntilGone(t, d.reconciler(stale))
	untouched(t, d.ns, "data-doomed-etcd-0")
}

func TestTheClaimsOfADeletionWaitForAPodThatOnlyTheAPIServerShows(t *testing.T) {
	t.Parallel()
	d := newDoomed(t)
	serve(t, d.ns, doomedCP)
	d.delete(t)
	r := d.reconciler(interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	}))
	for range 4 {
		if _, err := passOf(t, r, d.ns, doomedCP); err != nil {
			t.Fatal(err)
		}
	}
	if etcdOf(t, d) != nil {
		t.Fatal("four passes did not delete the StatefulSet")
	}
	untouched(t, d.ns, "data-doomed-etcd-0")
	if got, want := d.deleting(t), "the ControlPlane is being deleted: the StatefulSet is gone, and its claims go as the class says once its pods have ended: doomed-etcd-0"; got != want {
		t.Errorf("DatastoreReady says\n%q, want\n%q", got, want)
	}
	if err := etcdtest.Collect(t.Context(), k8s, d.ns, doomedCP); err != nil {
		t.Fatal(err)
	}
	d.passUntilGone(t, r)
	deleted(t, d.ns, "data-doomed-etcd-0")
}

func TestARecordThatNobodyCanReadHoldsUpNoDeletion(t *testing.T) {
	t.Parallel()
	d := newDoomed(t)
	etcd := etcdOf(t, d)
	patch := client.MergeFrom(etcd.DeepCopy())
	etcd.Annotations[lodiav1alpha1.EtcdSaysAnnotation] = "{no JSON"
	if err := k8s.Patch(t.Context(), etcd, patch); err != nil {
		t.Fatal(err)
	}
	d.delete(t)
	d.passUntilGone(t, d.reconciler(k8s))
	if etcdOf(t, d) != nil {
		t.Error("the ControlPlane went, and its StatefulSet stands")
	}
}

func TestARefusedStepOfADeletionIsToldWithItsAnswerAndHoldsTheRest(t *testing.T) {
	t.Parallel()
	const member = "PersistentVolumeClaim data-doomed-etcd-0"
	for _, row := range []struct {
		name, verb, object, step string
		etcdStands               bool
	}{
		{"the StatefulSet", "delete", "StatefulSet doomed-etcd", "the StatefulSet goes, then its snapshots and its claims as the class says", true},
		{"a claim", "delete", member, "the StatefulSet is gone, and its claims go as the class says", false},
		{"the ControlPlane's finalizer", "patch", "ControlPlane doomed", "the StatefulSet is gone, and its claims go as the class says", false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t)
			create(t, ownClaim(getControlPlane(t, d.ns, doomedCP), 0, d.ns))
			d.delete(t)
			tries := 0
			requests := &testenv.Requests{Answer: func(request string) error {
				if request != row.verb+" "+row.object {
					return nil
				}
				tries++
				return apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
			}}
			r := d.reconciler(requests.Writes(k8s))
			for range 4 {
				_, err := passOf(t, r, d.ns, doomedCP)
				if apistatus.Refused(err) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			want := "the ControlPlane is being deleted: " + row.step + "; the API server refuses Lodia's write of " + row.object + ": forbidden: denied by a policy"
			if message := d.deleting(t); message != want {
				t.Errorf("DatastoreReady says\n%q, want\n%q", message, want)
			}
			written := getControlPlane(t, d.ns, doomedCP).ResourceVersion
			if _, err := passOf(t, r, d.ns, doomedCP); !apistatus.Refused(err) {
				t.Errorf("the pass after a refusal returned %v, want the next one", err)
			}
			if after := getControlPlane(t, d.ns, doomedCP); tries != 2 || after.ResourceVersion != written {
				t.Errorf("after %d tries the status is\n%+v, want 2 and what the first wrote", tries, after.Status)
			}
			if stands := etcdOf(t, d) != nil; stands != row.etcdStands {
				t.Errorf("the StatefulSet stands: %t, want %t", stands, row.etcdStands)
			}
			d.passUntilGone(t, d.reconciler(k8s))
		})
	}
}

func TestALineOfADeletionComesOnceAndNotAtEachPass(t *testing.T) {
	t.Parallel()
	const times = 8
	for _, row := range []struct {
		name, refused string
		before        func(*testing.T, *doomed)
		lines         map[string]int
	}{
		{"a policy that keeps the StatefulSet", "delete StatefulSet doomed-etcd", func(*testing.T, *doomed) {}, map[string]int{"deleting the StatefulSet": 0}},
		{"a class that is gone, and a policy that keeps the ControlPlane", "patch ControlPlane doomed", func(t *testing.T, d *doomed) {
			create(t, ownClaim(getControlPlane(t, d.ns, doomedCP), 0, d.ns))
			if err := k8s.Delete(t.Context(), &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: d.ns}}); err != nil {
				t.Fatal(err)
			}
		}, map[string]int{"deleting the StatefulSet": 1, "keeping the claim": 1}},
		{"a StatefulSet of another's, and a policy that keeps the ControlPlane", "patch ControlPlane doomed", func(t *testing.T, d *doomed) {
			etcd := etcdOf(t, d)
			etcd.OwnerReferences[0].UID = "11111111-2222-3333-4444-555555555555"
			if err := k8s.Update(t.Context(), etcd); err != nil {
				t.Fatal(err)
			}
		}, map[string]int{"leaving the StatefulSet, its store and the claims it uses alone": 1}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			d := newDoomed(t)
			row.before(t, d)
			d.delete(t)
			requests := &testenv.Requests{Answer: func(request string) error {
				if request != row.refused {
					return nil
				}
				return apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
			}}
			now := clocktesting.NewFakePassiveClock(time.Now())
			r := operatorBy(requests.Writes(k8s), now)
			var lines logLines
			for range times {
				if _, err := r.Reconcile(lines.into(t.Context()), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: d.ns, Name: doomedCP}}); err != nil && !apistatus.Refused(err) {
					t.Fatal(err)
				}
				now.SetTime(now.Now().Add(time.Minute))
			}
			for message, want := range row.lines {
				if n := strings.Count(lines.text(), `"msg"="`+message+`"`); n != want {
					t.Errorf("%d passes wrote %q %d times, want %d:\n%s", times, message, n, want, lines.text())
				}
			}
		})
	}
}

type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) into(ctx context.Context) context.Context {
	return logf.IntoContext(ctx, funcr.New(func(_, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.lines = append(l.lines, args)
	}, funcr.Options{}))
}

func (l *logLines) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}
