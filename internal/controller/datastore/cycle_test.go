// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/testenv"
)

func TestAnEtcdOfAnotherControlPlaneCountsAsNone(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "anothers-etcd"
	createClass(t, newClass(cp, "Retain"))
	heldTenant(t, ns, cp, cp, nil)
	predecessors := interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		err := c.Get(ctx, key, obj, opts...)
		if etcd, ok := obj.(*druidv1alpha1.Etcd); ok && err == nil {
			etcd.OwnerReferences[0].UID = "another"
		}
		return err
	}})
	mustPass(t, &datastore.BackupRehearsalReconciler{Client: predecessors, Druid: newDruid()}, ns, cp)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore {
		t.Errorf("beside the Etcd of a ControlPlane with another UID BackupReady is %+v, want %s", c, lodiav1alpha1.ReasonWaitingForDatastore)
	}
}

func TestAnEtcdThatCannotBeReadIsNoAnswerForBackupReady(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "unread", "")
	create(t, cp)
	create(t, druidsEtcd(cp, *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))))
	if _, err := passOf(t, &datastore.BackupRehearsalReconciler{Client: unreadable(&druidv1alpha1.Etcd{}), Druid: newDruid()}, ns, cp.Name); !errors.Is(err, errUnanswered) {
		t.Errorf("the pass that could not read the Etcd returned %v", err)
	}
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp.Name).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c != nil {
		t.Errorf("the pass that could not read the Etcd wrote BackupReady %+v", c)
	}
}

func TestABackupRehearsalWhoseStatusWritesConflictComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "overtaken", "")
	cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	result, err := passOf(t, &datastore.BackupRehearsalReconciler{Client: testenv.Overtaken(k8s), Druid: newDruid()}, ns, cp.Name)
	wantConflict(t, result, err)
}

func TestAPassOnACacheBehindTheBackupRehearsalsLastWriteSendsNoRequest(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "behind", "")
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	var requests testenv.Requests
	server := requests.Server(k8s)
	result, err := passOf(t, &datastore.BackupRehearsalReconciler{Client: server, Record: testenv.Behind(t, cp), Druid: newDruid()}, ns, cp.Name)
	if err != nil || result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind the backup rehearsal's last write returned %+v, %v after %d requests, want a requeue after %s and none", result, err, requests.Sent(), consistency.Stale)
	}
}

func TestBackupReadyOfAPausedOrDeletedControlPlaneStaysAsItIs(t *testing.T) {
	t.Parallel()
	for name, hold := range map[string]func(t *testing.T, cp *lodiav1alpha1.ControlPlane){
		"paused": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { setPaused(t, cp.Namespace, cp.Name, true) },
		"deleted": func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			if err := k8s.Delete(t.Context(), cp); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			ns := leftAlone(t)
			cp := controlPlane(ns, "held", "")
			cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
			create(t, cp)
			hold(t, cp)
			mustPass(t, &datastore.BackupRehearsalReconciler{Client: k8s, Druid: newDruid()}, ns, cp.Name)
			if c := meta.FindStatusCondition(getControlPlane(t, ns, cp.Name).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c != nil {
				t.Errorf("a pass wrote BackupReady %+v", c)
			}
		})
	}
}
