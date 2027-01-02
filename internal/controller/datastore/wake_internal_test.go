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

func TestAStatefulSetBringsTheBuilderAPassOnlyForWhatAPassReads(t *testing.T) {
	now := metav1.Now()
	for name, c := range map[string]struct {
		change func(*appsv1.StatefulSet)
		want   bool
	}{
		"its generation":          {func(s *appsv1.StatefulSet) { s.Generation = 2 }, true},
		"its UID":                 {func(s *appsv1.StatefulSet) { s.UID = "another" }, true},
		"its owner":               {func(s *appsv1.StatefulSet) { s.OwnerReferences[0].UID = "b" }, true},
		"its deletion":            {func(s *appsv1.StatefulSet) { s.DeletionTimestamp = &now }, true},
		"its first cluster":       {func(s *appsv1.StatefulSet) { s.Annotations[lodiav1alpha1.EtcdFormedAnnotation] = "{}" }, true},
		"what its members say":    {func(s *appsv1.StatefulSet) { s.Annotations[lodiav1alpha1.EtcdSaysAnnotation] = "{}" }, true},
		"its replicas":            {func(s *appsv1.StatefulSet) { s.Status.Replicas = 1 }, true},
		"its ready members":       {func(s *appsv1.StatefulSet) { s.Status.ReadyReplicas = 1 }, true},
		"its updated members":     {func(s *appsv1.StatefulSet) { s.Status.UpdatedReplicas = 1 }, true},
		"its available members":   {func(s *appsv1.StatefulSet) { s.Status.AvailableReplicas = 1 }, true},
		"its newest revision":     {func(s *appsv1.StatefulSet) { s.Status.UpdateRevision = "rev" }, true},
		"what its controller saw": {func(s *appsv1.StatefulSet) { s.Status.ObservedGeneration = 1 }, true},
		"its revision before":     {func(s *appsv1.StatefulSet) { s.Status.CurrentRevision = "rev" }, false},
		"its labels":              {func(s *appsv1.StatefulSet) { s.Labels = map[string]string{"example.com/seen": "yes"} }, false},
	} {
		before := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", UID: "one", Generation: 1, Annotations: map[string]string{}, OwnerReferences: []metav1.OwnerReference{{UID: "a"}}}}
		after := before.DeepCopy()
		c.change(after)
		if got := etcdWatch.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}); got != c.want {
			t.Errorf("a change of %s brings a pass: %t, want %t", name, got, c.want)
		}
	}
}
