// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	"go.lodia.io/lodia/internal/wake/waketest"
)

func TestTheDatastoreWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, datastoreWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"metadata.annotations[lodia.io/keep-snapshots]", "metadata.finalizers[lodia.io/datastore]",
		"status.target.operatorRevision", "status.target.datastoreClass",
		"status.components.apiServer.memberRestoreDetectionTime", "status.components.controllerManager.memberRestoreDetectionTime", "status.components.scheduler.memberRestoreDetectionTime",
		"status.conditions[DatastoreReady].status", "status.conditions[DatastoreReady].reason",
		"status.restore", "status.memberRestore", "status.snapshots",
	)
}

func TestTheRehearsalOfBackupsWakesForWhatItReads(t *testing.T) {
	waketest.Wakes(t, backupRehearsalWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.conditions[DatastoreReady].status",
		"status.conditions[BackupReady].status", "status.conditions[BackupReady].reason",
	)
}

func TestTheBackupReconcilerWakesForWhatItReadsOfASource(t *testing.T) {
	waketest.Wakes(t, sourceWatch,
		"metadata.uid", "metadata.generation", "metadata.deletionTimestamp", "spec",
		"status.target.version", "status.components.apiServer.version",
		"status.conditions[DatastoreReady].status", "status.conditions[DatastoreReady].reason", "status.conditions[DatastoreReady].observedGeneration",
		"status.restore",
	)
}
