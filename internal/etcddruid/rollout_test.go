// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"context"
	"errors"
	"testing"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
)

func holding(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, druidv1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	return fake.NewClientBuilder().WithScheme(s).WithObjects(objects...).Build()
}

func storeOf(t *testing.T, e *etcddruid.Engine, reader client.Reader) *etcddruid.Store {
	t.Helper()
	store, err := e.Get(t.Context(), reader, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestTheMembersOfADeletedEtcdOfTheSameNameAreNotReady(t *testing.T) {
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: "new"}, Spec: druidv1alpha1.EtcdSpec{Replicas: 1}}
	for _, c := range []struct {
		owner metav1.ObjectMeta
		want  int32
	}{{etcd.ObjectMeta, 1}, {metav1.ObjectMeta{Name: "dev-etcd", UID: "old"}, 0}} {
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(c.owner)}},
			Status:     appsv1.StatefulSetStatus{Replicas: 1, ReadyReplicas: 1},
		}
		reader := holding(t, etcd, sts)
		e := &etcddruid.Engine{}
		store := storeOf(t, e, reader)
		rollout, err := e.Rollout(t.Context(), reader, reader, store)
		if err != nil {
			t.Fatal(err)
		}
		if got := store.ReadyMembers(rollout); got != c.want {
			t.Errorf("a StatefulSet of the Etcd with UID %s gives the one with UID %s %d ready members, want %d", c.owner.UID, etcd.UID, got, c.want)
		}
	}
}

type counting struct {
	client.Reader
	reads int
}

func (c *counting) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.reads++
	return c.Reader.Get(ctx, key, obj, opts...)
}

func TestTheStatefulSetIsReadLiveOnceForEachRequestThatEtcdDruidHasServed(t *testing.T) {
	asked := func(uid types.UID, run string, served bool) *druidv1alpha1.Etcd {
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: uid, Generation: 1, Annotations: map[string]string{
				lodiav1alpha1.OperatorRevisionAnnotation: "v2", lodiav1alpha1.EtcdReconcileRequestedAnnotation: "1/v2/" + run,
			}},
			Spec: druidv1alpha1.EtcdSpec{Replicas: 1},
			Status: druidv1alpha1.EtcdStatus{ObservedGeneration: new(int64(1)), LastOperation: &druidapicommon.LastOperation{
				RunID: "after-" + run, Type: druidv1alpha1.LastOperationTypeReconcile, State: druidv1alpha1.LastOperationStateSucceeded,
			}},
		}
		if !served {
			etcd.Status.LastOperation.RunID = run
		}
		return etcd
	}
	at := func(uid types.UID, generation, observed int64) *appsv1.StatefulSet {
		owner := metav1.ObjectMeta{Name: "dev-etcd", UID: uid}
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", Generation: generation, OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(owner)}},
			Status:     appsv1.StatefulSetStatus{ObservedGeneration: observed, Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1},
		}
	}
	e := &etcddruid.Engine{}
	for _, c := range []struct {
		name       string
		etcd       *druidv1alpha1.Etcd
		cached     int64
		read       int
		rolledOut  bool
		thenForget bool
	}{
		{"a request that is not served", asked("a", "x", false), 1, 0, false, false},
		{"once it is served", asked("a", "x", true), 1, 1, false, false},
		{"in the next pass", asked("a", "x", true), 2, 0, true, false},
		{"the next request, served", asked("a", "y", true), 2, 1, false, false},
		{"an Etcd made again under the name", asked("b", "y", true), 1, 1, false, true},
		{"after the ControlPlane was gone", asked("b", "y", true), 1, 1, false, false},
	} {
		cache, live := holding(t, c.etcd, at(c.etcd.UID, c.cached, c.cached)), &counting{Reader: holding(t, at(c.etcd.UID, c.cached+1, c.cached))}
		store := storeOf(t, e, cache)
		rollout, err := e.Rollout(t.Context(), cache, live, store)
		if err != nil {
			t.Fatal(err)
		}
		if live.reads != c.read || store.RolledOut(rollout) != c.rolledOut {
			t.Errorf("%s the StatefulSet is read live %d times, and the etcd has rolled out: %t, want %d and %t", c.name, live.reads, store.RolledOut(rollout), c.read, c.rolledOut)
		}
		if c.thenForget {
			e.Forget(types.NamespacedName{Namespace: "team-a", Name: "dev"})
		}
	}
	store := storeOf(t, e, holding(t, asked("c", "z", true)))
	failing := failingReader{errors.New("injected: the API server does not answer")}
	if _, err := e.Rollout(t.Context(), holding(t), failing, store); !errors.Is(err, failing.err) {
		t.Errorf("a live read that fails returned %v, want its error", err)
	}
	if !e.RolloutDue(store) {
		t.Error("a live read that failed is not made again")
	}
}

func TestHowManyMembersAreUpdatedIsUnknownUntilEtcdDruidHasServedTheLastRequest(t *testing.T) {
	for _, c := range []struct {
		name, request, run string
		stands             bool
		want               *int32
	}{
		{"while etcd-druid's annotation is still there", "3/v2/first", "second", true, nil},
		{"after a reconcile that ended under an older request", "2/v2/first", "second", false, nil},
		{"after a reconcile that had started before the request", "3/v2/first", "first", false, nil},
		{"once the request is served", "3/v2/first", "second", false, new(int32(1))},
	} {
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: "a", Generation: 3, Annotations: map[string]string{
				lodiav1alpha1.OperatorRevisionAnnotation: "v2", lodiav1alpha1.EtcdReconcileRequestedAnnotation: c.request,
			}},
			Spec: druidv1alpha1.EtcdSpec{Replicas: 1},
			Status: druidv1alpha1.EtcdStatus{ObservedGeneration: new(int64(3)), LastOperation: &druidapicommon.LastOperation{
				RunID: c.run, Type: druidv1alpha1.LastOperationTypeReconcile, State: druidv1alpha1.LastOperationStateSucceeded,
			}},
		}
		if c.stands {
			metav1.SetMetaDataAnnotation(&etcd.ObjectMeta, druidv1alpha1.DruidOperationAnnotation, druidv1alpha1.DruidOperationReconcile)
		}
		reader := holding(t, etcd, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", Generation: 1, OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(etcd.ObjectMeta)}},
			Status:     appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1},
		})
		e := &etcddruid.Engine{}
		store := storeOf(t, e, reader)
		rollout, err := e.Rollout(t.Context(), reader, reader, store)
		if err != nil {
			t.Fatal(err)
		}
		if got := store.UpdatedMembers(rollout); !ptr.Equal(got, c.want) {
			t.Errorf("%s, with the generation observed and the member available, %d members are counted as updated, want %d (-1 is unknown)", c.name, ptr.Deref(got, -1), ptr.Deref(c.want, -1))
		}
	}
}

type failingReader struct{ err error }

func (f failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return f.err
}

func (f failingReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return f.err
}
