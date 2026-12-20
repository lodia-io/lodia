// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
)

func TestTheMembersOfADeletedEtcdOfTheSameNameAreNotReady(t *testing.T) {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, druidv1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", UID: "new"}, Spec: druidv1alpha1.EtcdSpec{Replicas: 1}}
	for _, c := range []struct {
		owner metav1.ObjectMeta
		want  int32
	}{{etcd.ObjectMeta, 1}, {metav1.ObjectMeta{Name: "dev-etcd", UID: "old"}, 0}} {
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", OwnerReferences: []metav1.OwnerReference{druidv1alpha1.GetAsOwnerReference(c.owner)}},
			Status:     appsv1.StatefulSetStatus{Replicas: 1, ReadyReplicas: 1},
		}
		reader := fake.NewClientBuilder().WithScheme(s).WithObjects([]client.Object{etcd, sts}...).Build()
		e := &etcddruid.Engine{}
		store, err := e.Get(t.Context(), reader, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
		if err != nil {
			t.Fatal(err)
		}
		rollout, err := e.Rollout(t.Context(), reader, store)
		if err != nil {
			t.Fatal(err)
		}
		if got := store.ReadyMembers(rollout); got != c.want {
			t.Errorf("a StatefulSet of the Etcd with UID %s gives the one with UID %s %d ready members, want %d", c.owner.UID, etcd.UID, got, c.want)
		}
	}
}
