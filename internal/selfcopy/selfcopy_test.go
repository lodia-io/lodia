// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package selfcopy_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"go.lodia.io/lodia/internal/selfcopy"
)

func TestToCopiesTheRunningBinary(t *testing.T) {
	to := filepath.Join(t.TempDir(), "lodia")

	if err := selfcopy.To(to); err != nil {
		t.Fatal(err)
	}

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(to)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(to)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) || info.Mode().Perm()&0o111 != 0o111 {
		t.Errorf("the copy has %d bytes and the mode %v, want the %d of the running binary, executable", len(got), info.Mode(), len(want))
	}
}
