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

func TestTheMetricsPageListsEveryMetricAndNoOther(t *testing.T) {
	page := read(t, "docs", "reference", "metrics.md")
	golden := read(t, "internal", "metrics", "testdata", "metrics.prom")
	metrics := regexp.MustCompile(`(?m)^# HELP (\S+)`).FindAllStringSubmatch(golden, -1)
	if len(metrics) == 0 {
		t.Fatal("the golden holds no metric")
	}
	for _, metric := range metrics {
		if !strings.Contains(page, "| `"+metric[1]+"` |") {
			t.Errorf("docs/reference/metrics.md has no row for %s", metric[1])
		}
	}
	for _, row := range regexp.MustCompile("(?m)^\\| `(\\w+)` \\|").FindAllStringSubmatch(page, -1) {
		if !strings.Contains(golden, "# HELP "+row[1]+" ") {
			t.Errorf("docs/reference/metrics.md has a row for %s, which Lodia does not serve", row[1])
		}
	}
}

func TestAnExampleNamesTheNewestMinorLodiaRuns(t *testing.T) {
	minors := versions.Minors()
	newest := minors[len(minors)-1]
	example := regexp.MustCompile(`(?m)(?:^|[^/\w.])(v(1\.\d+)\.\d+)\b`)
	texts := map[string]string{"README.md": read(t, "README.md")}
	for name, page := range pages(t) {
		if !strings.HasPrefix(name, "decisions/") {
			texts["docs/"+name] = page
		}
	}
	manifests, err := filepath.Glob(filepath.Join("..", "..", "docs", "examples", "*.yaml"))
	if err != nil || len(manifests) == 0 {
		t.Fatalf("docs/examples has no manifest: %v", err)
	}
	for _, file := range manifests {
		texts["docs/examples/"+filepath.Base(file)] = read(t, "docs", "examples", filepath.Base(file))
	}
	for name, text := range texts {
		for _, match := range example.FindAllStringSubmatch(text, -1) {
			if match[2] != newest {
				t.Errorf("%s names %s, want a patch of %s, the newest minor Lodia runs", name, match[1], newest)
			}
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
