// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdtest_test

import (
	"testing"

	"go.lodia.io/lodia/internal/testenv"
)

func TestOnlyTestFilesImportIt(t *testing.T) {
	testenv.ImportedByTestsAlone(t, "go.lodia.io/lodia/internal/etcd/etcdtest")
}
