// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"errors"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/testenv"
)

func TestAnEtcdOfAnotherControlPlaneCountsAsNone(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "anothers-etcd", "")
	create(t, cp)
	predecessor := cp.DeepCopy()
	predecessor.UID = "11111111-2222-3333-4444-555555555555"
	runsEtcd(t, k8s, predecessor, spaceQuota)
	mustPass(t, &datastore.BackupRehearsalReconciler{Client: k8s}, ns, cp.Name)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp.Name).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore {
		t.Errorf("beside the etcd of a ControlPlane with another UID BackupReady is %+v, want %s", c, lodiav1alpha1.ReasonWaitingForDatastore)
	}
}

func TestAnEtcdThatCannotBeReadIsNoAnswerForBackupReady(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "unread", "")
	create(t, cp)
	if _, err := passOf(t, &datastore.BackupRehearsalReconciler{Client: unreadable(&appsv1.StatefulSet{})}, ns, cp.Name); !errors.Is(err, errUnanswered) {
		t.Errorf("the pass that could not read the StatefulSet returned %v", err)
	}
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp.Name).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c != nil {
		t.Errorf("the pass that could not read the StatefulSet wrote BackupReady %+v", c)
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
	result, err := passOf(t, &datastore.BackupRehearsalReconciler{Client: testenv.Overtaken(k8s)}, ns, cp.Name)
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
	result, err := passOf(t, &datastore.BackupRehearsalReconciler{Client: server, Record: testenv.Behind(t, cp)}, ns, cp.Name)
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
			mustPass(t, &datastore.BackupRehearsalReconciler{Client: k8s}, ns, cp.Name)
			if c := meta.FindStatusCondition(getControlPlane(t, ns, cp.Name).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c != nil {
				t.Errorf("a pass wrote BackupReady %+v", c)
			}
		})
	}
}
