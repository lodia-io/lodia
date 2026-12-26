// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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
		rollout, err := e.Rollout(t.Context(), reader, reader, &etcddruid.Memory{}, store)
		if err != nil {
			t.Fatal(err)
		}
		if got := store.ReadyMembers(rollout); got != c.want {
			t.Errorf("a StatefulSet of the Etcd with UID %s gives the one with UID %s %d ready members, want %d", c.owner.UID, etcd.UID, got, c.want)
		}
	}
}

func TestAMemberThatDoesNotStartEndsTheCountOfThoseThatAreReady(t *testing.T) {
	const full = "0/3 nodes are available: 3 Insufficient memory."
	pod := func(ordinal int, change func(*corev1.Pod)) *corev1.Pod {
		etcd := metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: druidv1alpha1.GetOrdinalPodName(etcd, ordinal), Namespace: "team-a", Labels: druidv1alpha1.GetDefaultLabels(etcd)}}
		p.Labels[druidv1alpha1.LabelAppNameKey] = "dev-etcd"
		if change != nil {
			change(p)
		}
		return p
	}
	unscheduled := func(p *corev1.Pod) {
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: full}}
	}
	leaving := func(p *corev1.Pod) {
		unscheduled(p)
		p.DeletionTimestamp, p.Finalizers = new(metav1.Now()), []string{"test/held"}
	}
	for _, c := range []struct {
		name     string
		pods     []client.Object
		replicas int32
		ready    int32
		formed   bool
		scale    bool
		reason   string
		want     string
	}{
		{name: "a new etcd without a node", pods: []client.Object{pod(0, unscheduled), pod(1, unscheduled), pod(2, unscheduled)}, replicas: 3, reason: lodiav1alpha1.ReasonProvisioning, want: "Etcd dev-etcd has 0 of 3 members ready; pod dev-etcd-0 is not scheduled: " + full},
		{name: "one that had a quorum", pods: []client.Object{pod(0, nil), pod(1, unscheduled), pod(2, nil)}, replicas: 3, formed: true, reason: lodiav1alpha1.ReasonQuorumLost, want: "Etcd dev-etcd has 0 of 3 members ready; pod dev-etcd-1 is not scheduled: " + full},
		{name: "one that has it", pods: []client.Object{pod(0, nil), pod(1, nil), pod(2, unscheduled)}, replicas: 3, ready: 2, reason: lodiav1alpha1.ReasonReady, want: "Etcd dev-etcd has quorum, 2 of 3 members ready; pod dev-etcd-2 is not scheduled: " + full},
		{name: "one whose StatefulSet is not scaled yet", pods: []client.Object{pod(0, nil)}, replicas: 1, ready: 1, scale: true, reason: lodiav1alpha1.ReasonReady, want: "Etcd dev-etcd has quorum, 1 of 3 members ready, while etcd-druid scales it"},
		{name: "one whose StatefulSet is scaled", pods: []client.Object{pod(0, nil), pod(1, unscheduled), pod(2, nil)}, replicas: 3, ready: 1, scale: true, reason: lodiav1alpha1.ReasonReady, want: "Etcd dev-etcd has quorum, 1 of 3 members ready, while etcd-druid scales it; pod dev-etcd-1 is not scheduled: " + full},
		{name: "a pod that is being deleted", pods: []client.Object{pod(0, leaving), pod(1, nil), pod(2, nil)}, replicas: 3, reason: lodiav1alpha1.ReasonProvisioning, want: "Etcd dev-etcd has 0 of 3 members ready"},
		{name: "a pod that the API server refuses", pods: []client.Object{pod(0, nil), pod(1, nil)}, replicas: 3, ready: 2, reason: lodiav1alpha1.ReasonReady, want: "Etcd dev-etcd has quorum, 2 of 3 members ready; StatefulSet dev-etcd has 2 of 3 pods: see its events"},
		{name: "a refused pod beside one without a node", pods: []client.Object{pod(1, unscheduled)}, replicas: 3, reason: lodiav1alpha1.ReasonProvisioning, want: "Etcd dev-etcd has 0 of 3 members ready; pod dev-etcd-1 is not scheduled: " + full},
	} {
		t.Run(c.name, func(t *testing.T) {
			etcd := &druidv1alpha1.Etcd{
				ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: "own", Generation: 1},
				Spec:       druidv1alpha1.EtcdSpec{Replicas: 3},
				Status:     druidv1alpha1.EtcdStatus{ObservedGeneration: new(int64(1))},
			}
			if c.formed {
				etcd.Annotations = map[string]string{lodiav1alpha1.EtcdFormedAnnotation: "own"}
			}
			if c.scale {
				etcd.Status.Conditions = []druidv1alpha1.Condition{{Type: druidv1alpha1.ConditionTypeScaleOperationComplete, Status: druidv1alpha1.ConditionFalse, Reason: druidv1alpha1.ScaleOperationReasonScalingOut}}
			}
			sts := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(etcd.ObjectMeta)}},
				Spec:       appsv1.StatefulSetSpec{Replicas: new(c.replicas)},
				Status:     appsv1.StatefulSetStatus{Replicas: c.replicas, ReadyReplicas: c.ready},
			}
			reader := holding(t, append(c.pods, etcd, sts)...)
			e := &etcddruid.Engine{}
			store := storeOf(t, e, reader)
			rollout, err := e.Rollout(t.Context(), reader, reader, &etcddruid.Memory{}, store)
			if err != nil {
				t.Fatal(err)
			}
			unstarted, err := e.Unstarted(t.Context(), reader, store, rollout)
			if err != nil {
				t.Fatal(err)
			}
			if got := store.Readiness(rollout, nil, unstarted); got.Reason != c.reason || got.Message != c.want {
				t.Errorf("DatastoreReady is %s %q, want %s %q", got.Reason, got.Message, c.reason, c.want)
			}
		})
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
	e, memory := &etcddruid.Engine{}, &etcddruid.Memory{}
	for _, c := range []struct {
		name      string
		etcd      *druidv1alpha1.Etcd
		cached    int64
		read      int
		rolledOut bool
	}{
		{"a request that is not served", asked("a", "x", false), 1, 0, false},
		{"once it is served", asked("a", "x", true), 1, 1, false},
		{"in the next pass", asked("a", "x", true), 2, 0, true},
		{"the next request, served", asked("a", "y", true), 2, 1, false},
		{"an Etcd made again under the name", asked("b", "y", true), 1, 1, false},
	} {
		cache, live := holding(t, c.etcd, at(c.etcd.UID, c.cached, c.cached)), &counting{Reader: holding(t, at(c.etcd.UID, c.cached+1, c.cached))}
		store := storeOf(t, e, cache)
		rollout, err := e.Rollout(t.Context(), cache, live, memory, store)
		if err != nil {
			t.Fatal(err)
		}
		if live.reads != c.read || store.RolledOut(rollout) != c.rolledOut {
			t.Errorf("%s the StatefulSet is read live %d times, and the etcd has rolled out: %t, want %d and %t", c.name, live.reads, store.RolledOut(rollout), c.read, c.rolledOut)
		}
	}
	store := storeOf(t, e, holding(t, asked("c", "z", true)))
	failing := failingReader{errors.New("injected: the API server does not answer")}
	if _, err := e.Rollout(t.Context(), holding(t), failing, memory, store); !errors.Is(err, failing.err) {
		t.Errorf("a live read that fails returned %v, want its error", err)
	}
	if !e.RolloutDue(memory, store) {
		t.Error("a live read that failed is not made again")
	}
}

func TestHowManyMembersAreUpdatedIsUnknownUntilEtcdDruidHasServedTheLastRequest(t *testing.T) {
	const processing, succeeded = druidv1alpha1.LastOperationStateProcessing, druidv1alpha1.LastOperationStateSucceeded
	asked := func(generation int64, run string, state druidapicommon.LastOperationState, annotations map[string]string) *druidv1alpha1.Etcd {
		annotations[lodiav1alpha1.OperatorRevisionAnnotation] = "v2"
		return &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: "a", Generation: generation, Annotations: annotations},
			Spec:       druidv1alpha1.EtcdSpec{Replicas: 1},
			Status: druidv1alpha1.EtcdStatus{ObservedGeneration: new(generation), LastOperation: &druidapicommon.LastOperation{
				RunID: run, Type: druidv1alpha1.LastOperationTypeReconcile, State: state,
			}},
		}
	}
	for _, c := range []struct {
		name, request, run string
		state              druidapicommon.LastOperationState
		stands             bool
		served             int64
		want               *int32
	}{
		{"while etcd-druid's annotation is still there", "3/v2/first", "second", succeeded, true, 0, nil},
		{"after a reconcile that ended under an older request", "2/v2/first", "second", succeeded, false, 0, nil},
		{"after a reconcile that had started before the request", "3/v2/first", "first", succeeded, false, 0, nil},
		{"while a reconcile runs that no pass has seen end", "3/v2/first", "second", processing, false, 0, nil},
		{"once the request is served", "3/v2/first", "second", succeeded, false, 0, new(int32(1))},
		{"while etcd-druid reconciles the same spec once more", "3/v2/first", "third", processing, false, 3, new(int32(1))},
		{"while the first reconcile of the next generation runs", "3/v2/second", "third", processing, false, 2, nil},
	} {
		annotations := map[string]string{lodiav1alpha1.EtcdReconcileRequestedAnnotation: c.request}
		if c.stands {
			annotations[druidv1alpha1.DruidOperationAnnotation] = druidv1alpha1.DruidOperationReconcile
		}
		etcd := asked(3, c.run, c.state, annotations)
		reader := holding(t, etcd, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", Generation: 1, OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(etcd.ObjectMeta)}},
			Status:     appsv1.StatefulSetStatus{ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1},
		})
		e, memory := &etcddruid.Engine{}, &etcddruid.Memory{}
		if c.served != 0 {
			before := e.StoreOf(asked(c.served, "second", succeeded, map[string]string{lodiav1alpha1.EtcdReconcileRequestedAnnotation: fmt.Sprintf("%d/v2/first", c.served)}))
			if _, err := e.Rollout(t.Context(), reader, reader, memory, before); err != nil {
				t.Fatal(err)
			}
		}
		store := storeOf(t, e, reader)
		rollout, err := e.Rollout(t.Context(), reader, reader, memory, store)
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
