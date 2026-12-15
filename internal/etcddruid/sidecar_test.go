// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
)

func TestOnlyTheReadyMembersSayWhereTheyMeanToSave(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := druidv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	etcd := func(prefix string) *druidv1alpha1.Etcd {
		return &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"},
			Spec: druidv1alpha1.EtcdSpec{Backup: druidv1alpha1.BackupSpec{Store: &druidv1alpha1.StoreSpec{
				Provider: new(druidv1alpha1.StorageProvider("S3")), Container: new("backups"), Prefix: prefix, SecretRef: &corev1.SecretReference{Name: "dev-etcd-backup"},
			}}},
		}
	}
	moved := etcd("new")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(moved).WithStatusSubresource(&corev1.Pod{}).Build()
	e := &etcddruid.Engine{}
	store, err := e.Get(ctx, c, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := func(want string) {
		t.Helper()
		got, err := e.Elsewhere(ctx, c, store)
		if err != nil || got != want {
			t.Errorf("the members are elsewhere: %q, %v; want %q", got, err, want)
		}
	}

	elsewhere("no member of Etcd dev-etcd is ready")
	if err := druidtest.RunMembers(ctx, c, etcd("old"), true, true); err != nil {
		t.Fatal(err)
	}
	elsewhere("member dev-etcd-0 saves to S3 backups/old, and Etcd dev-etcd names S3 backups/new")
	if err := druidtest.RunMembers(ctx, c, moved, true); err != nil {
		t.Fatal(err)
	}
	elsewhere("member dev-etcd-1 saves to S3 backups/old, and Etcd dev-etcd names S3 backups/new")
	pod := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "team-a", Name: "dev-etcd-1"}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions[0].Status = corev1.ConditionFalse
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	elsewhere("")
}
