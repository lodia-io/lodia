// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (conformance || gateway)

package e2e

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"sigs.k8s.io/yaml"
)

func runConformance(ctx context.Context, t *testing.T, access *tenantAccess, outputDir, version string) {
	t.Helper()
	if focus := os.Getenv("CONFORMANCE_FOCUS"); focus != "" {
		runHydrophone(ctx, t, access, outputDir, "--focus", focus, "--extra-ginkgo-args=--fail-on-empty=true")
		return
	}
	runHydrophone(ctx, t, access, outputDir, "--conformance")
	list := conformanceList(ctx, t, version)
	passed := passedSpecs(t, filepath.Join(outputDir, "junit_01.xml"))
	missing := slices.DeleteFunc(slices.Clone(list), func(test string) bool { return slices.Contains(passed, test) })
	for _, test := range missing {
		t.Errorf("did not pass, though hydrophone exited 0, as it does over a test that skipped itself: %s", test)
	}
	t.Logf("%d of the %d conformance tests of %s passed", len(list)-len(missing), len(list), version)
}

func conformanceList(ctx context.Context, t *testing.T, version string) []string {
	t.Helper()
	out, err := exec.CommandContext(ctx, "go", "mod", "download", "-json", "k8s.io/kubernetes@"+version).Output()
	var module struct{ Dir, Error string }
	if jsonErr := json.Unmarshal(out, &module); err != nil || jsonErr != nil {
		t.Fatalf("download k8s.io/kubernetes %s: %v %v %s", version, err, jsonErr, module.Error)
	}
	raw, err := os.ReadFile(filepath.Join(module.Dir, "test", "conformance", "testdata", "conformance.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var tests []struct {
		Codename string `json:"codename"`
	}
	if err := yaml.Unmarshal(raw, &tests); err != nil || len(tests) == 0 {
		t.Fatalf("the conformance list of %s holds %d tests: %v", version, len(tests), err)
	}
	var names []string
	for _, test := range tests {
		names = append(names, test.Codename)
	}
	return names
}
