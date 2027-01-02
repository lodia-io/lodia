// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"go/build"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

var lastWords = []string{"verify", "test"}

func TestALastWordIsGreenOnlyWhenEveryPartPassed(t *testing.T) {
	w := readWorkflow(t, ciWorkflow)
	needed := map[string]bool{}
	for _, word := range lastWords {
		job := w.Jobs[word]
		if job.If != "always()" {
			t.Errorf("%s runs if %q, so it is skipped after a part that failed, and GitHub takes a skipped check for a passed one", word, job.If)
		}
		if len(job.Steps) != 1 || job.Steps[0].If != nil || job.Steps[0].ContinueOnError != nil || job.ContinueOnError != nil {
			t.Fatalf("%s is %+v, want one step that always runs and whose failure is the job's", word, job)
		}
		says := func(results map[string]string) error {
			needs := map[string]map[string]any{}
			for part, result := range results {
				needs[part] = map[string]any{"result": result, "outputs": map[string]any{}}
			}
			raw, err := json.Marshal(needs)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-e", "-c", job.Steps[0].Run)
			cmd.Env = os.Environ()
			for name, value := range job.Steps[0].Env {
				cmd.Env = append(cmd.Env, name+"="+strings.ReplaceAll(value, "${{ toJSON(needs) }}", string(raw)))
			}
			return cmd.Run()
		}
		results := map[string]string{}
		for _, part := range w.needs(word) {
			needed[part], results[part] = true, "success"
		}
		if err := says(results); err != nil {
			t.Errorf("%s fails although every part passed: %v", word, err)
		}
		for part := range results {
			for _, result := range []string{"failure", "cancelled", "skipped"} {
				results[part] = result
				if says(results) == nil {
					t.Errorf("%s passes with the %s of %s", word, result, part)
				}
			}
			results[part] = "success"
		}
	}
	for name, job := range w.Jobs {
		switch {
		case needed[name]:
			if job.If != "" || job.ContinueOnError != nil {
				t.Errorf("the part %s runs if %q with continue-on-error %v, want neither", name, job.If, job.ContinueOnError)
			}
		case name != publishJob && name != "docs" && !strings.HasPrefix(name, "e2e") && !slices.Contains(lastWords, name):
			t.Errorf("main does not require %s by name, and none of %v needs it, so a pull request merges when it fails", name, lastWords)
		}
	}
}

func TestEachCommandOfMakeVerifyRunsInAJobThatHoldsAMerge(t *testing.T) {
	w := readWorkflow(t, ciWorkflow)
	holding := []string{"docs"}
	for _, word := range lastWords {
		holding = append(holding, w.needs(word)...)
	}
	const suites = "test-suites"
	ran := map[string]bool{}
	var tested []string
	for _, name := range holding {
		job := w.Jobs[name]
		for _, s := range job.Steps {
			args, isMake := strings.CutPrefix(s.Run, "make ")
			if !isMake || job.If != "" || s.If != nil || s.ContinueOnError != nil {
				continue
			}
			if !strings.HasPrefix(args, suites) {
				for _, command := range commandsOf(t, args) {
					ran[command] = true
				}
				continue
			}
			for _, part := range job.Strategy.Matrix.Suites {
				tested = append(tested, packagesOf(t, strings.ReplaceAll(args, "${{ matrix.suites }}", part))...)
			}
		}
	}
	slices.Sort(tested)

	if diff := cmp.Diff(packagesOf(t, suites), tested); diff != "" {
		t.Errorf("the packages that CI tests, against those of make %s (-want +got):\n%s", suites, diff)
	}
	split := commandsOf(t, suites)
	for _, command := range commandsOf(t, "verify") {
		if !ran[command] && !slices.Contains(split, command) {
			t.Errorf("make verify runs %q, and no job of %v does", command, holding)
		}
	}
}

func commandsOf(t *testing.T, args string) []string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "-c", "env -u MAKEFLAGS -u SUITES -u SUITES_TIMEOUT -u VERIFY_SKIP make --no-print-directory --dry-run "+args)
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v", cmd, err)
	}
	recursion := regexp.MustCompile(`^\S*make --no-print-directory `)
	var commands []string
	for line := range strings.Lines(string(out)) {
		if !recursion.MatchString(line) {
			commands = append(commands, strings.TrimSpace(line))
		}
	}
	return commands
}

func packagesOf(t *testing.T, suites string) []string {
	t.Helper()
	commands := commandsOf(t, suites)
	_, args, _ := strings.Cut(commands[len(commands)-1], " go test ")
	args = regexp.MustCompile(`-(timeout|parallel) \S+`).ReplaceAllString(args, "")
	cmd := exec.CommandContext(t.Context(), "bash", "-c", "go list "+args)
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v", cmd, err)
	}
	return strings.Fields(string(out))
}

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
