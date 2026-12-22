// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	"go.lodia.io/lodia/internal/wake/waketest"
)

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
