// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestRenovateSeesEveryPinnedToolAndEachManagerFindsAVersionInItsFiles(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(root, ".github", "renovate.json5"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		CustomManagers []struct {
			ManagerFilePatterns []string `json:"managerFilePatterns"`
			MatchStrings        []string `json:"matchStrings"`
		} `json:"customManagers"`
	}
	if err := yaml.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	if len(config.CustomManagers) == 0 {
		t.Fatal("renovate.json5 has no custom managers")
	}
	tracked, err := git(t.Context(), root, "ls-files")
	if err != nil {
		t.Fatal(err)
	}
	files := strings.Fields(string(tracked))

	digest, found := regexp.MustCompile(`[a-f0-9]{64}`), map[string][][]int{}
	for _, manager := range config.CustomManagers {
		unmatched := manager.MatchStrings
		for _, pattern := range manager.ManagerFilePatterns {
			named := regexp.MustCompile(strings.Trim(pattern, "/"))
			if !slices.ContainsFunc(files, named.MatchString) {
				t.Errorf("no file is called %s", pattern)
			}
			for _, file := range files {
				if !named.MatchString(file) {
					continue
				}
				content, err := os.ReadFile(filepath.Join(root, file))
				if err != nil {
					t.Fatal(err)
				}
				before := len(found[file])
				for _, expression := range manager.MatchStrings {
					compiled := regexp.MustCompile(expression)
					if text := compiled.Find(content); digest.Match(text) && compiled.SubexpIndex("currentDigest") < 0 {
						t.Errorf("Renovate would move %q in %s without its digest", text, file)
					}
					matches := compiled.FindAllIndex(content, -1)
					if len(matches) == 0 {
						continue
					}
					found[file] = append(found[file], matches...)
					unmatched = slices.DeleteFunc(slices.Clone(unmatched), func(s string) bool { return s == expression })
				}
				if len(found[file]) == before {
					t.Errorf("Renovate finds no version in %s with %q", file, manager.MatchStrings)
				}
			}
		}
		if len(unmatched) > 0 {
			t.Errorf("Renovate finds nothing in %q with %q", manager.ManagerFilePatterns, unmatched)
		}
	}
	for file, pin := range map[string]string{".github/workflows/ci.yml": `SHA256: \S+`, "Makefile": `\S+@v\d\S*`, "internal/versions/versions.go": `const Etcd\w+ = "\S+"`} {
		content, err := os.ReadFile(filepath.Join(root, file))
		if err != nil {
			t.Fatal(err)
		}
		pins := regexp.MustCompile(pin).FindAllIndex(content, -1)
		if len(pins) == 0 {
			t.Errorf("%s has nothing like %q", file, pin)
		}
		for _, at := range pins {
			if !slices.ContainsFunc(found[file], func(m []int) bool { return m[0] <= at[0] && at[1] <= m[1] }) {
				t.Errorf("Renovate does not see %q in %s", content[at[0]:at[1]], file)
			}
		}
	}
}
