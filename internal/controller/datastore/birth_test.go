// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/testenv"
)

var etcdWrites = []string{"apply StatefulSet dev-etcd", "apply Service dev-etcd", "apply Service dev-etcd-client", "apply NetworkPolicy dev-etcd"}

func unborn(t *testing.T) (string, *controlplane.Reconciler) {
	t.Helper()
	ns := namespace(t)
	createClass(t, newClass(ns, "Retain"))
	return ns, decidedTenant(t, ns, "dev", ns)
}

func ofEtcd(requests []string) []string {
	return slices.DeleteFunc(requests, func(request string) bool { return !strings.Contains(request, " dev-etcd") })
}

func bornEmpty(t *testing.T, ns string) *appsv1.StatefulSet {
	t.Helper()
	etcd := getEtcd(t, ns, "dev")
	if birth := etcd.Annotations[lodiav1alpha1.EtcdBirthAnnotation]; birth != `{"from":"empty"}` {
		t.Errorf("the birth on record is %q, want one from empty", birth)
	}
	return etcd
}

func TestTheFirstPassWritesTheEtcdWithItsBirthAndTheThirdSendsNothing(t *testing.T) {
	t.Parallel()
	ns, r := unborn(t)
	var requests testenv.Requests
	r.Client = requests.Writes(k8s)
	mustPass(t, r, ns, "dev")
	if sent := ofEtcd(requests.Take()); !slices.Equal(sent, etcdWrites) {
		t.Errorf("the first pass sent %q, want %q", sent, etcdWrites)
	}
	created := bornEmpty(t, ns)
	for _, key := range managedBy(t, created, metav1.ManagedFieldsOperationApply) {
		if strings.Contains(key, "f:replicas") || slices.ContainsFunc([]string{lodiav1alpha1.EtcdBornAnnotation, lodiav1alpha1.EtcdFormedAnnotation, lodiav1alpha1.EtcdSeedingAnnotation, lodiav1alpha1.EtcdSaysAnnotation},
			func(record string) bool { return strings.HasSuffix(key, "f:"+record) }) {
			t.Errorf("the builder owns %s, which the members' controller writes", key)
		}
	}
	for i, want := range [][]string{etcdWrites[:1], nil} {
		mustPass(t, r, ns, "dev")
		if sent := ofEtcd(requests.Take()); !slices.Equal(sent, want) {
			t.Errorf("pass %d sent %q, want %q", i+2, sent, want)
		}
		if after := getEtcd(t, ns, "dev"); after.ResourceVersion != created.ResourceVersion {
			t.Errorf("pass %d moved the StatefulSet from resourceVersion %s to %s", i+2, created.ResourceVersion, after.ResourceVersion)
		}
	}

	serve(t, ns, "dev")
	served := getEtcd(t, ns, "dev")
	next := operatorAt(k8s, revision)
	for range 2 {
		mustPass(t, next, ns, "dev")
	}
	if after := bornEmpty(t, ns); after.ResourceVersion != served.ResourceVersion {
		t.Errorf("the passes of another operator over what the members' controller wrote changed the StatefulSet from\n%+v\nto\n%+v", served, after)
	}
}

func TestAFirstPassThatBreaksOffAtAWriteIsFinishedByTheNextWithTheSameBirth(t *testing.T) {
	t.Parallel()
	injected := errors.New("injected: the API server does not answer")
	for _, sent := range []bool{false, true} {
		for _, write := range etcdWrites {
			name := write + " never arrives"
			if sent {
				name = write + " gets no answer"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				ns, r := unborn(t)
				kind, object, _ := strings.Cut(strings.TrimPrefix(write, "apply "), " ")
				r.Client = interceptor.NewClient(k8s, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
					if !applies(obj, kind, object) {
						return c.Apply(ctx, obj, opts...)
					}
					if sent {
						if err := c.Apply(ctx, obj, opts...); err != nil {
							return err
						}
					}
					return injected
				}})
				if _, err := passOf(t, r, ns, "dev"); !errors.Is(err, injected) {
					t.Fatalf("the pass returned %v, want the write's error", err)
				}
				var uid any
				if etcd := (&appsv1.StatefulSet{}); k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "dev-etcd"}, etcd) == nil {
					uid = etcd.UID
				}
				mustPass(t, operatorAt(k8s, revision), ns, "dev")
				if etcd := bornEmpty(t, ns); uid != nil && etcd.UID != uid {
					t.Errorf("the next pass left the StatefulSet with UID %s, want the %s that the first created", etcd.UID, uid)
				}
				for _, object := range []client.Object{&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd"}}, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-client"}}, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd"}}} {
					if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: object.GetName()}, object); err != nil {
						t.Errorf("after the next pass %T: %v", object, err)
					}
				}
			})
		}
	}
}

func TestATenantWhoseEtcdAndClaimAPersonDeletesUnderAPauseBeginsEmptyAgain(t *testing.T) {
	t.Parallel()
	ns, r := unborn(t)
	mustPass(t, r, ns, "dev")
	serve(t, ns, "dev")
	mustPass(t, r, ns, "dev")
	before, claim := getEtcd(t, ns, "dev"), contract.EtcdClaimName("dev", 0)
	setPaused(t, ns, "dev", true)
	if err := errors.Join(k8s.Delete(t.Context(), before), k8s.Delete(t.Context(), getClaim(t, ns, claim))); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, "dev")
	if err := etcdtest.Collect(t.Context(), k8s, ns, "dev"); err != nil {
		t.Fatal(err)
	}
	removeClaim(t, ns, claim)
	setPaused(t, ns, "dev", false)
	mustPass(t, r, ns, "dev")
	if etcd := bornEmpty(t, ns); etcd.UID == before.UID {
		t.Errorf("the StatefulSet has the UID %s of the one that was deleted", etcd.UID)
	}
}

func TestNoBirthIsDecidedWhereTheCacheAloneShowsNoStatefulSet(t *testing.T) {
	t.Parallel()
	none := apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "statefulsets"}, "dev-etcd")
	unanswered := errors.New("injected: the API server does not answer")
	hides := func(answer error) client.WithWatch {
		return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.StatefulSet); ok {
				return answer
			}
			return c.Get(ctx, key, obj, opts...)
		}})
	}
	for _, c := range []struct {
		name   string
		live   client.WithWatch
		exists bool
		sent   []string
		wrong  func(error) bool
	}{
		{"the live read finds it", k8s, true, etcdWrites, func(err error) bool { return err != nil }},
		{"it comes after the live read", hides(none), true, etcdWrites[:3], func(err error) bool { return err != nil && !apierrors.IsConflict(err) }},
		{"the live read fails", hides(unanswered), false, nil, func(err error) bool { return !errors.Is(err, unanswered) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ns, r := unborn(t)
			var uid any
			if c.exists {
				mustPass(t, r, ns, "dev")
				serve(t, ns, "dev")
				uid = getEtcd(t, ns, "dev").UID
			}
			before := &appsv1.StatefulSetList{}
			if err := k8s.List(t.Context(), before, client.InNamespace(ns)); err != nil {
				t.Fatal(err)
			}
			var requests testenv.Requests
			_, err := passOf(t, builder(requests.Writes(hides(none)), c.live, revision), ns, "dev")
			if c.wrong(err) {
				t.Errorf("the pass returned %v", err)
			}
			if sent := ofEtcd(requests.Take()); !slices.Equal(sent, c.sent) {
				t.Errorf("the pass sent %q, want %q", sent, c.sent)
			}
			after := &appsv1.StatefulSetList{}
			if err := k8s.List(t.Context(), after, client.InNamespace(ns)); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after.Items, before.Items) {
				t.Errorf("the pass changed the StatefulSets from\n%+v\nto\n%+v", before.Items, after.Items)
			}
			mustPass(t, operatorAt(k8s, revision), ns, "dev")
			if etcd := bornEmpty(t, ns); c.exists && etcd.UID != uid {
				t.Errorf("the next pass left the StatefulSet with UID %s, want %s", etcd.UID, uid)
			}
		})
	}
}

func TestNoEtcdIsMadeForAControlPlaneThatOnlyTheCacheStillShows(t *testing.T) {
	t.Parallel()
	unanswered := errors.New("injected: the API server does not answer")
	goes := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
		t.Helper()
		held := client.MergeFrom(cp.DeepCopy())
		cp.Finalizers = nil
		if err := errors.Join(k8s.Patch(t.Context(), cp, held), k8s.Delete(t.Context(), cp)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name   string
		change func(*testing.T, *lodiav1alpha1.ControlPlane)
		live   client.Reader
		fails  error
	}{
		{"it is being deleted", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			if err := k8s.Delete(t.Context(), cp); err != nil {
				t.Fatal(err)
			}
		}, k8s, nil},
		{"it is gone", goes, k8s, nil},
		{"it is paused", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { setPaused(t, cp.Namespace, cp.Name, true) }, k8s, nil},
		{"another has its name", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			goes(t, cp)
			create(t, controlPlane(cp.Namespace, cp.Name, cp.Namespace))
		}, k8s, nil},
		{"the live read gets no answer", func(*testing.T, *lodiav1alpha1.ControlPlane) {}, interceptor.NewClient(k8s, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
					return unanswered
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}), unanswered},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ns := namespace(t)
			createClass(t, newClass(ns, "Retain"))
			decidedTenant(t, ns, "dev", ns, func(cp *lodiav1alpha1.ControlPlane) {
				controllerutil.AddFinalizer(cp, lodiav1alpha1.DatastoreFinalizer)
			})
			shown := getControlPlane(t, ns, "dev")
			c.change(t, shown.DeepCopy())
			var requests testenv.Requests
			result, err := passOf(t, builder(requests.Writes(caching(shown)), c.live, revision), ns, "dev")
			if sent := slices.DeleteFunc(requests.Take(), func(request string) bool { return !slices.Contains(etcdWrites, request) }); len(sent) > 0 {
				t.Errorf("the pass sent %q, want nothing of an etcd", sent)
			}
			if c.fails == nil {
				wantConflict(t, result, err)
			} else if !errors.Is(err, c.fails) {
				t.Errorf("the pass returned %v, want the live read's error", err)
			}
		})
	}
}

func TestTheControlPlaneIsReadLiveOnceInTheLifeOfItsEtcd(t *testing.T) {
	t.Parallel()
	ns, _ := unborn(t)
	var requests testenv.Requests
	passes := func(r *controlplane.Reconciler, which string, want int) {
		t.Helper()
		mustPass(t, r, ns, "dev")
		read := slices.DeleteFunc(requests.Take(), func(request string) bool { return request != "get ControlPlane dev" })
		if len(read) != want {
			t.Errorf("the pass %s read the ControlPlane live %d times, want %d", which, len(read), want)
		}
	}
	r := builder(k8s, requests.Server(k8s), revision)
	passes(r, "that makes the etcd", 1)
	passes(r, "after that", 0)
	serve(t, ns, "dev")
	passes(r, "that finds the etcd serving", 0)
	passes(builder(k8s, requests.Server(k8s), revision), "of the next process", 0)
}

func TestARecordThatNobodyCanReadEndsThePassBeforeItDecidesAnything(t *testing.T) {
	t.Parallel()
	for _, key := range []string{lodiav1alpha1.EtcdBirthAnnotation, lodiav1alpha1.EtcdFormedAnnotation, lodiav1alpha1.EtcdSaysAnnotation} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			ns, r := unborn(t)
			mustPass(t, r, ns, "dev")
			serve(t, ns, "dev")
			etcd := getEtcd(t, ns, "dev")
			patch := client.MergeFrom(etcd.DeepCopy())
			etcd.Annotations[key] = "{no JSON"
			if err := k8s.Patch(t.Context(), etcd, patch); err != nil {
				t.Fatal(err)
			}
			loseCertificate(t, ns, "dev")
			var requests testenv.Requests
			unchanged(t, getControlPlane(t, ns, "dev"), func() {
				if _, err := passOf(t, operatorAt(requests.Writes(k8s), revision), ns, "dev"); err == nil || !strings.Contains(err.Error(), key) {
					t.Errorf("the pass returned %v, want an error that names %s", err, key)
				}
			})
			if sent := requests.Take(); len(sent) > 0 {
				t.Errorf("the pass sent %q, want nothing", sent)
			}
		})
	}
}
