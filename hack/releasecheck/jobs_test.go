// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"go/build"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestEveryTestThatAJobNamesExistsUnderTheTagsOfItsJob(t *testing.T) {
	command := regexp.MustCompile(`go test (?:.*-tags (\S+) )?.*-run '\^\(?([\w|]+)\)?\$' .*\./([\w/]+)`)
	seen := 0
	for job, recipe := range recipesOfJobs(t) {
		for line := range strings.Lines(recipe) {
			if !strings.Contains(line, "go test ") || !strings.Contains(line, " -run ") {
				continue
			}
			found := command.FindStringSubmatch(line)
			if found == nil {
				t.Errorf("%s: no test and package can be read from %q", job, line)
				continue
			}
			tags, dir := strings.Split(found[1], ","), found[3]
			tests := testsOf(t, dir, tags)
			for name := range strings.SplitSeq(found[2], "|") {
				seen++
				if !slices.Contains(tests, name) {
					t.Errorf("%s runs %s, which %s does not have under the tags %q: go test then passes and runs nothing", job, name, dir, tags)
				}
			}
		}
	}
	if seen == 0 {
		t.Error("no job names a test")
	}
}

func recipesOfJobs(t *testing.T) map[string]string {
	t.Helper()
	files, err := filepath.Glob(workflowFile("*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	expression := regexp.MustCompile(`\$\{\{.*?\}\}`)
	recipes := map[string]string{}
	for _, file := range files {
		for _, job := range readWorkflow(t, filepath.Base(file)).Jobs {
			for _, s := range job.Steps {
				args, ok := strings.CutPrefix(s.Run, "make ")
				if !ok || strings.HasPrefix(args, "release-") {
					continue
				}
				cmd := exec.CommandContext(t.Context(), "bash", "-c", "make --dry-run "+expression.ReplaceAllString(args, "any"))
				cmd.Dir = root
				out, err := cmd.Output()
				if err != nil {
					t.Fatalf("%s: %v", cmd, err)
				}
				recipes[filepath.Base(file)+": "+s.Run] = string(out)
			}
		}
	}
	return recipes
}

func testsOf(t *testing.T, dir string, tags []string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(root, dir, "*_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	runner := build.Default
	runner.GOOS, runner.BuildTags = "linux", tags
	declared := regexp.MustCompile(`(?m)^func (Test\w+)\(`)
	var tests []string
	for _, file := range files {
		built, err := runner.MatchFile(filepath.Split(file))
		if err != nil {
			t.Fatal(err)
		}
		if !built {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, found := range declared.FindAllSubmatch(source, -1) {
			tests = append(tests, string(found[1]))
		}
	}
	return tests
}
