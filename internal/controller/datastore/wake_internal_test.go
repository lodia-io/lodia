// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/wake"
	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTheRehearsalOfBackupsWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, backupRehearsalWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[DatastoreReady].status",
		"status.conditions[BackupReady].status", "status.conditions[BackupReady].reason",
	)
}

func TestTheRecoveryOfAFullEtcdWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, wake.On(spaceReads, spaceWakes),
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[DatastoreReady].reason", "status.restore",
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

func TestTheRehearsalOfBackupsWakesForTheCredentialsOfItsStoreAndForNoOtherSecret(t *testing.T) {
	for _, row := range []struct {
		name   string
		labels map[string]string
		wakes  bool
	}{
		{"dev-etcd-backup", map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}, true},
		{"dev-etcd-server-7", map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}, false},
		{"dev-etcd-backup", map[string]string{lodiav1alpha1.ControlPlaneLabel: "prod"}, false},
		{"dev-etcd-backup", nil, false},
	} {
		secret := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: row.name, Labels: row.labels}}
		if wakes := isBackupSecret(secret); wakes != row.wakes {
			t.Errorf("Secret %s labelled %v wakes the rehearsal: %t, want %t", row.name, row.labels, wakes, row.wakes)
		}
	}
}

func TestAnotherMessageOfAConditionThatItWritesDoesNotWakeTheBackupReconciler(t *testing.T) {
	for _, own := range []string{lodiav1alpha1.ConditionReady, lodiav1alpha1.ConditionCopyDeleted} {
		before := &lodiav1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "nightly", ResourceVersion: "1"},
			Status:     lodiav1alpha1.BackupStatus{Conditions: []metav1.Condition{{Type: own, Status: metav1.ConditionFalse, Reason: "Example", Message: "a"}}},
		}
		after := before.DeepCopy()
		after.ResourceVersion, after.Status.Conditions[0].Message = "2", "b"
		if ownWatch.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}) {
			t.Errorf("another message of %s wakes it", own)
		}
	}
}

func TestTheBackupReconcilerWakesForWhatItReadsOfASource(t *testing.T) {
	waketest.Wakes(t, sourceWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.target.version", "status.components.apiServer.version",
		"status.conditions[DatastoreReady].status", "status.conditions[DatastoreReady].reason", "status.conditions[DatastoreReady].observedGeneration",
		"status.restore", "status.encryption.missingKey",
	)
}
