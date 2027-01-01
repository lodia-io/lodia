// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/wake"
	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTheRehearsalOfBackupsWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, backupRehearsalWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
	)
}

func TestTheRehearsalOfBackupsWakesForAnotherStatefulSetUnderTheNameAndNotForAnotherStatus(t *testing.T) {
	set := func(uid types.UID, ready int32) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{UID: uid}, Status: appsv1.StatefulSetStatus{ReadyReplicas: ready}}
	}
	if comesOrGoes.Update(event.UpdateEvent{ObjectOld: set("a", 0), ObjectNew: set("a", 1)}) {
		t.Error("another status of the StatefulSet wakes it")
	}
	if !comesOrGoes.Update(event.UpdateEvent{ObjectOld: set("a", 0), ObjectNew: set("b", 0)}) {
		t.Error("a StatefulSet that replaced another while the watch was down does not wake it")
	}
}

func TestTheRecoveryOfAFullEtcdWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, wake.On(spaceReads, spaceWakes),
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[DatastoreReady].reason",
	)
}

func TestTheReconcilerOfTheEncryptionKeysWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, wake.On(encryptionReads, encryptionWakes),
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[AccessReady].status[False→True]", "status.conditions[AccessReady].status[Unknown→True]",
		"status.conditions[AccessReady].status[True→False]", "status.conditions[AccessReady].status[True→Unknown]",
		"status.conditions[DatastoreReady].status[False→True]", "status.conditions[DatastoreReady].status[Unknown→True]",
		"status.conditions[DatastoreReady].status[True→False]", "status.conditions[DatastoreReady].status[True→Unknown]",
	)
}

func TestAnotherMessageOfAConditionThatItWritesDoesNotWakeTheBackupReconciler(t *testing.T) {
	before := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "nightly", ResourceVersion: "1"},
		Status:     lodiav1alpha1.BackupStatus{Conditions: []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: "Example", Message: "a"}}},
	}
	after := before.DeepCopy()
	after.ResourceVersion, after.Status.Conditions[0].Message = "2", "b"
	if ownWatch.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}) {
		t.Error("another message of Ready wakes it")
	}
}

func TestTheBackupReconcilerWakesForWhatItReadsOfASource(t *testing.T) {
	waketest.Wakes(t, sourceWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[DatastoreReady].status", "status.conditions[DatastoreReady].reason", "status.conditions[DatastoreReady].observedGeneration",
	)
}
