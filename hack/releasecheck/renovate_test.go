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

func TestEveryManagerOfRenovateFindsAVersionInEachFileItNames(t *testing.T) {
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
				matches := func(expression string) bool { return regexp.MustCompile(expression).Match(content) }
				if !slices.ContainsFunc(manager.MatchStrings, matches) {
					t.Errorf("Renovate finds no version in %s with %q", file, manager.MatchStrings)
				}
				unmatched = slices.DeleteFunc(slices.Clone(unmatched), matches)
			}
		}
		if len(unmatched) > 0 {
			t.Errorf("Renovate finds nothing in %q with %q", manager.ManagerFilePatterns, unmatched)
		}
	}
}
