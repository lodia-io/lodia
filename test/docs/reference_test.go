// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package docs

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/versions"
)

func read(t *testing.T, name ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(append([]string{"..", ".."}, name...)...))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestEveryMetricIsDocumented(t *testing.T) {
	page := read(t, "docs", "reference", "metrics.md")
	metrics := regexp.MustCompile(`(?m)^# HELP (\S+)`).FindAllStringSubmatch(read(t, "internal", "metrics", "testdata", "metrics.prom"), -1)
	if len(metrics) == 0 {
		t.Fatal("the golden holds no metric")
	}
	for _, metric := range metrics {
		if !strings.Contains(page, "| `"+metric[1]+"` |") {
			t.Errorf("docs/reference/metrics.md has no row for %s", metric[1])
		}
	}
}

func TestEveryMinorIsDocumentedWithItsEndOfSupport(t *testing.T) {
	page := read(t, "docs", "reference", "versions.md")
	for _, minor := range versions.Minors() {
		end, ok := versions.EndOfSupport(minor)
		if !ok {
			t.Fatalf("%s has no end of support", minor)
		}
		if row := fmt.Sprintf("| %s | %s |", minor, end.Format(time.DateOnly)); !strings.Contains(page, row) {
			t.Errorf("docs/reference/versions.md has no row %q", row)
		}
	}
}
