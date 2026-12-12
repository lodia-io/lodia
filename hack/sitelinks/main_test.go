// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func TestALinkThatLeavesTheDocsPointsAtGitHub(t *testing.T) {
	root := fstest.MapFS{
		"README.md":               {},
		"internal/versions/a.go":  {},
		"docs/README.md":          {},
		"docs/decisions/audit.md": {},
	}
	for _, tc := range []struct{ name, page, want string }{
		{"a file", "[a](../../README.md)", "[a](https://github.com/lodia-io/lodia/blob/c0/README.md)"},
		{"a heading of a file", "[a](../../README.md#status)", "[a](https://github.com/lodia-io/lodia/blob/c0/README.md#status)"},
		{"a directory", "[a](../../internal/versions/)", "[a](https://github.com/lodia-io/lodia/tree/c0/internal/versions)"},
		{"two on one line", "[a](../../README.md), [b](../README.md)", "[a](https://github.com/lodia-io/lodia/blob/c0/README.md), [b](../README.md)"},
		{"a page of the docs", "[a](../README.md#installation)", "[a](../README.md#installation)"},
		{"the docs themselves", "[a](../)", "[a](../)"},
		{"a heading of the page", "[a](#why)", "[a](#why)"},
		{"another site", "[a](https://kubernetes.io/docs/)", "[a](https://kubernetes.io/docs/)"},
		{"a code block", "```sh\n[a](../../README.md)\n```\n[a](../../README.md)", "```sh\n[a](../../README.md)\n```\n[a](https://github.com/lodia-io/lodia/blob/c0/README.md)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rewrite(root, "docs/decisions/audit.md", "c0", []byte(tc.page))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestALinkToNoFileIsRefusedAndNamed(t *testing.T) {
	for _, target := range []string{"gone.md", "../../gone.go", "../../../outside.md"} {
		_, err := rewrite(fstest.MapFS{"docs/README.md": {}}, "docs/decisions/audit.md", "c0", []byte("[a]("+target+")"))
		if err == nil || !strings.Contains(err.Error(), "docs/decisions/audit.md links "+target) {
			t.Errorf("%s: got %v", target, err)
		}
	}
}

func TestTheCopyHoldsEveryFileOfTheDocs(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "docs")
	root := fstest.MapFS{
		"README.md":           {},
		"docs/README.md":      {Data: []byte("[a](../README.md)")},
		"docs/assets/a.css":   {Data: []byte("[a](../README.md)")},
		"docs/api/example.md": {Data: []byte("plain")},
	}
	if err := run(root, "c0", dst); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"README.md":      "[a](https://github.com/lodia-io/lodia/blob/c0/README.md)",
		"assets/a.css":   "[a](../README.md)",
		"api/example.md": "plain",
	} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("%s: got %q, want %q", name, got, want)
		}
	}
}
