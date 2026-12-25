// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"

	"go.lodia.io/lodia/internal/versions"
)

func TestTheConformanceSuiteRunsEveryNightOnTheNewestPatchOfEachMinor(t *testing.T) {
	var want []string
	for _, minor := range versions.Minors() {
		latest, _ := versions.Latest(minor)
		want = append(want, latest)
	}
	conformance := readWorkflow(t, "nightly.yml").Jobs["conformance"]

	if diff := cmp.Diff(want, conformance.Strategy.Matrix.Version); diff != "" {
		t.Errorf("the versions of nightly.yml, against those of internal/versions (-want +got):\n%s", diff)
	}
	const run = "make conformance E2E_NODE_VERSION=${{ matrix.version }}"
	if !slices.ContainsFunc(conformance.Steps, func(s step) bool { return s.Run == run }) {
		t.Errorf("no step of nightly.yml runs %q, so its jobs do not run their versions", run)
	}
}
