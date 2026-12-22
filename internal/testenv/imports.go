// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// ImportedByTestsAlone fails t for every package of the module that imports pkg outside its test files.
// It runs in the directory of pkg, two below that of the module.
func ImportedByTestsAlone(t *testing.T, pkg string) {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-f", `{{.ImportPath}} {{join .Imports " "}}`, "../../...").Output()
	if err != nil {
		t.Fatal(err)
	}
	var seen int
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		seen++
		// The two packages of helpers for tests may use one another.
		if slices.Contains(fields[1:], pkg) && fields[0] != "go.lodia.io/lodia/internal/buildertest" {
			t.Errorf("%s imports %s outside its test files", fields[0], pkg)
		}
	}
	if seen == 0 {
		t.Fatal("go list found no package")
	}
}
