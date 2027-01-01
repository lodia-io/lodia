// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestTheStoresClientLinksNothingOfKubernetes(t *testing.T) {
	const lodia = "go.lodia.io/lodia/"
	ours := []string{"internal/etcdpage", "internal/objectstore"}
	cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "./internal/objectstore")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps ./internal/objectstore: %v", err)
	}
	links := strings.Fields(string(out))
	if !slices.Contains(links, lodia+"internal/objectstore") {
		t.Fatalf("go list -deps ./internal/objectstore does not name the package:\n%s", out)
	}
	for _, link := range links {
		if strings.HasPrefix(link, "k8s.io/") || strings.HasPrefix(link, "sigs.k8s.io/") {
			t.Errorf("internal/objectstore links %s", link)
		}
		if own, ok := strings.CutPrefix(link, lodia); ok && !slices.Contains(ours, own) {
			t.Errorf("internal/objectstore links %s, and of Lodia's own packages only %v may be in it", link, ours)
		}
	}
}
