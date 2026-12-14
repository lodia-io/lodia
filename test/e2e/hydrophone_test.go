// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (conformance || restore || gateway)

package e2e

import (
	"context"
	"encoding/xml"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/clientcmd"
)

const hydrophone = "sigs.k8s.io/hydrophone@v0.8.0"

func runHydrophone(ctx context.Context, t *testing.T, access *tenantAccess, outputDir string, args ...string) {
	t.Helper()
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(access.kubeconfig, kubeconfig); err != nil {
		t.Fatal(err)
	}
	args = append([]string{"run", hydrophone, "--kubeconfig", kubeconfig, "--output-dir", outputDir, "--parallel", "4", "--disable-progress-status"}, args...)
	run := exec.CommandContext(ctx, "go", args...)
	run.Stdout, run.Stderr = os.Stdout, os.Stderr
	start := time.Now()
	err := run.Run()
	t.Logf("go %s ran for %s", strings.Join(args, " "), time.Since(start).Round(time.Second))
	if err != nil {
		t.Fatal(err)
	}
}

func passedSpecs(t *testing.T, file string) []string {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Suites []struct {
			Cases []struct {
				Name   string `xml:"name,attr"`
				Status string `xml:"status,attr"`
			} `xml:"testcase"`
		} `xml:"testsuite"`
	}
	if err := xml.Unmarshal(raw, &report); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	var passed []string
	for _, suite := range report.Suites {
		for _, c := range suite.Cases {
			if spec, ok := strings.CutPrefix(c.Name, "[It] "); ok && c.Status == "passed" {
				passed = append(passed, spec)
			}
		}
	}
	return passed
}
