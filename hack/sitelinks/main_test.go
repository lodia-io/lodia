// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

const github = "https://github.com/lodia-io/lodia"

func TestALinkThatLeavesTheSitePointsAtGitHub(t *testing.T) {
	root := fstest.MapFS{
		"README.md":                {Data: []byte("# Lodia\n\n## Status\n")},
		"internal/versions/a.go":   {},
		"docs/README.md":           {Data: []byte("# Lodia\n\n## What stays yours\n")},
		"docs/guides/audit.md":     {Data: []byte("# Audit\n\n## Turn it on\n")},
		"docs/decisions/audit.md":  {Data: []byte("# The policy is in the `ControlPlane`\n\n## Why\n")},
		"docs/review-checklist.md": {},
	}
	for _, tc := range []struct{ name, page, want string }{
		{"a file", "[a](../../README.md)", "[a](" + github + "/blob/c0/README.md)"},
		{"a heading of a file", "[a](../../README.md#status)", "[a](" + github + "/blob/c0/README.md#status)"},
		{"a directory", "[a](../../internal/versions/)", "[a](" + github + "/tree/c0/internal/versions)"},
		{"two on one line", "[a](../../README.md), [b](../README.md)", "[a](" + github + "/blob/c0/README.md), [b](../README.md)"},
		{"a decision", "[a](../decisions/audit.md#why)", "[a](" + github + "/blob/c0/docs/decisions/audit.md#why)"},
		{"a heading with code in it", "[a](../decisions/audit.md#the-policy-is-in-the-controlplane)", "[a](" + github + "/blob/c0/docs/decisions/audit.md#the-policy-is-in-the-controlplane)"},
		{"the decisions", "[a](../decisions/)", "[a](" + github + "/tree/c0/docs/decisions)"},
		{"the review checklist", "[a](../review-checklist.md)", "[a](" + github + "/blob/c0/docs/review-checklist.md)"},
		{"a page of the site", "[a](../README.md#what-stays-yours)", "[a](../README.md#what-stays-yours)"},
		{"the site itself", "[a](../)", "[a](../)"},
		{"a heading of the page", "[a](#turn-it-on)", "[a](#turn-it-on)"},
		{"another site", "[a](https://kubernetes.io/docs/)", "[a](https://kubernetes.io/docs/)"},
		{"a code block", "```sh\n[a](../../README.md)\n```\n[a](../../README.md)", "```sh\n[a](../../README.md)\n```\n[a](" + github + "/blob/c0/README.md)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rewrite(root, "docs/guides/audit.md", "c0", []byte(tc.page))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestALinkToNoFileOrHeadingIsRefusedAndNamed(t *testing.T) {
	root := fstest.MapFS{
		"docs/README.md":       {Data: []byte("# Lodia\n\n```sh\n# in a block\n```\n")},
		"docs/guides/audit.md": {Data: []byte("# Audit\n")},
	}
	for _, target := range []string{"gone.md", "../../gone.go", "../../../outside.md", "../README.md#gone", "../README.md#in-a-block", "#gone"} {
		_, err := rewrite(root, "docs/guides/audit.md", "c0", []byte("[a]("+target+")"))
		if err == nil || !strings.Contains(err.Error(), "docs/guides/audit.md links "+target) {
			t.Errorf("%s: got %v", target, err)
		}
	}
}

func TestTheCopyHoldsWhatTheSiteShows(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "docs")
	root := fstest.MapFS{
		"README.md":                {},
		"docs/README.md":           {Data: []byte("[a](../README.md)")},
		"docs/assets/a.css":        {Data: []byte("[a](../README.md)")},
		"docs/guides/audit.md":     {Data: []byte("plain")},
		"docs/decisions/audit.md":  {Data: []byte("plain")},
		"docs/review-checklist.md": {Data: []byte("plain")},
	}
	if err := run(root, "c0", dst); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"README.md":       "[a](" + github + "/blob/c0/README.md)",
		"assets/a.css":    "[a](../README.md)",
		"guides/audit.md": "plain",
	} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("%s: got %q, want %q", name, got, want)
		}
	}
	for _, name := range []string{"decisions", "review-checklist.md"} {
		if _, err := os.Stat(filepath.Join(dst, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the copy holds %s: %v", name, err)
		}
	}
}

func TestAnAddressOfTheSiteNamesAPageOrAHeadingOfIt(t *testing.T) {
	root := fstest.MapFS{
		"README.md":               {Data: []byte("[a](https://docs.lodia.io/getting-started/), [b](https://docs.lodia.io/) and https://docs.lodia.io/install/#say-how-etcd-is-stored.")},
		"backup.go":               {Data: []byte("a := \"see https://docs.lodia.io/guides/audit/\"\nb := \"https://docs.lodia.io/install/\\n\"\n")},
		"docs/README.md":          {Data: []byte("# Lodia\n")},
		"docs/getting-started.md": {Data: []byte("# Run a first cluster\n")},
		"docs/install/README.md":  {Data: []byte("# Install\n\n## Say how etcd is stored\n")},
		"docs/guides/audit.md":    {Data: []byte("# Audit\n")},
		"docs/decisions/audit.md": {Data: []byte("# A decision\n")},
	}
	if err := addresses(root, []string{"README.md", "backup.go"}); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"gone/", "guides/", "install/#gone", "decisions/audit/"} {
		root["NOTES.txt"] = &fstest.MapFile{Data: []byte("   https://docs.lodia.io/" + target + "\n")}
		if err := addresses(root, []string{"README.md", "NOTES.txt"}); err == nil || !strings.Contains(err.Error(), "NOTES.txt links https://docs.lodia.io/"+target) {
			t.Errorf("%s: got %v", target, err)
		}
	}
	if err := addresses(root, []string{"gone.md"}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a file that is not there: got %v", err)
	}
}

func TestALinkOfADecisionIsCheckedToo(t *testing.T) {
	root := fstest.MapFS{"docs/decisions/audit.md": {Data: []byte("[a](gone.md)")}}
	err := run(root, "c0", filepath.Join(t.TempDir(), "docs"))
	if err == nil || !strings.Contains(err.Error(), "docs/decisions/audit.md links gone.md") {
		t.Errorf("got %v", err)
	}
}
