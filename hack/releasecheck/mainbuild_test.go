// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/mod/module"
)

const publishJob = "publish"

func TestABuildOfMainWaitsForEveryOtherJobOfCI(t *testing.T) {
	w := readWorkflow(t, ciWorkflow)

	waits := map[string]bool{}
	for _, name := range w.Jobs[publishJob].Needs.([]any) {
		waits[name.(string)] = true
	}
	want := map[string]bool{}
	for name := range w.Jobs {
		if name != publishJob {
			want[name] = true
		}
	}
	if diff := cmp.Diff(want, waits); diff != "" {
		t.Errorf("the jobs that %s of %s needs (-want +got):\n%s", publishJob, ciWorkflow, diff)
	}
}

func TestWhatVerifySkipsInCIRunsInAnotherJob(t *testing.T) {
	const verify = "verify"
	var skipped []string
	ran := map[string]bool{}
	for name, job := range readWorkflow(t, ciWorkflow).Jobs {
		for _, s := range job.Steps {
			targets, isMake := strings.CutPrefix(s.Run, "make ")
			if !isMake || job.If != "" || s.If != nil {
				continue
			}
			if name != verify {
				for target := range strings.FieldsSeq(targets) {
					ran[target] = true
				}
			} else if _, skip, skips := strings.Cut(targets, "VERIFY_SKIP="); skips {
				skipped = strings.Fields(strings.Trim(skip, "'"))
			}
		}
	}
	if len(skipped) == 0 {
		t.Fatalf("no VERIFY_SKIP in the job %s of %s", verify, ciWorkflow)
	}
	for _, target := range skipped {
		if !ran[target] {
			t.Errorf("the job %s of %s skips %s, and no other job runs make %s", verify, ciWorkflow, target, target)
		}
	}
}

func TestOnlyAPushToMainPublishesABuild(t *testing.T) {
	w := readWorkflow(t, ciWorkflow)

	if diff := cmp.Diff(map[string]any{"pull_request": nil, "push": map[string]any{"branches": []any{"main"}}}, w.On); diff != "" {
		t.Errorf("the triggers (-want +got):\n%s", diff)
	}
	if got, want := w.Jobs[publishJob].If, "github.event_name == 'push' && github.repository == 'lodia-io/lodia'"; got != want {
		t.Errorf("the job runs if %q, want %q", got, want)
	}
	granted := map[string]map[string]string{"workflow": w.Permissions}
	for name, job := range w.Jobs {
		if job.Permissions != nil {
			granted[name] = job.Permissions
		}
	}
	if diff := cmp.Diff(map[string]map[string]string{
		"workflow": {"contents": "read"},
		publishJob: {"contents": "read", "packages": "write", "id-token": "write"},
	}, granted); diff != "" {
		t.Errorf("the permissions (-want +got):\n%s", diff)
	}
}

func TestABuildOfMainIsPublishedAsAReleaseIsButForItsNameAndTheChartsAddress(t *testing.T) {
	release := map[string]step{}
	for _, s := range releaseSteps(t) {
		action, _, _ := strings.Cut(s.Uses, "@")
		s.Run = strings.ReplaceAll(s.Run, "$GITHUB_REF_NAME", "$TAG")
		release[action+s.Name] = s
	}
	const signer = " RELEASE_WORKFLOW=lodia-io/lodia/.github/workflows/ci.yml RELEASE_REF=refs/heads/main"
	source, chart, signed, verify := release[checkout], release[pushChart], release[sign], release[verifySigned]
	source.With = map[string]any{"persist-credentials": false}
	chart.Run += " CHART_REGISTRY=ghcr.io/lodia-io/charts-dev"
	signed.Run += signer
	verify.Run += signer
	want := []step{
		source, release[setupGo], release[cosign], release[setupHelm],
		{Name: "Name the build", Run: `echo "TAG=$(make --no-print-directory main-tag)" >> "$GITHUB_ENV"`},
		release[login], release[pushImages], chart, release[pull], signed, verify,
	}
	w := readWorkflow(t, ciWorkflow)
	job := w.Jobs[publishJob]

	if diff := cmp.Diff(want, job.Steps); diff != "" {
		t.Errorf("the steps of the job (-want +got):\n%s", diff)
	}
	if w.Env != nil || job.Env != nil {
		t.Errorf("the workflow sets the environment %v and the job %v, which every make call of the job reads", w.Env, job.Env)
	}
	if job.ContinueOnError != nil {
		t.Errorf("the job sets continue-on-error %v, so a build that failed leaves the run green", job.ContinueOnError)
	}
}

func TestABuildOfMainHasThePseudoVersionOfACommitWithNoReleaseBeforeIt(t *testing.T) {
	repo := t.TempDir()
	gitOutput(t, repo, "init", "--quiet", "--bare")
	for key, value := range map[string]string{
		"GIT_AUTHOR_NAME": "test", "GIT_AUTHOR_EMAIL": "test@example.invalid", "GIT_AUTHOR_DATE": "2026-12-18T09:00:00+02:00",
		"GIT_COMMITTER_NAME": "test", "GIT_COMMITTER_EMAIL": "test@example.invalid", "GIT_COMMITTER_DATE": "2026-12-19T01:37:26+02:00",
	} {
		t.Setenv(key, value)
	}
	commit := gitOutput(t, repo, "commit-tree", "-m", "A change", gitOutput(t, repo, "hash-object", "-t", "tree", "-w", os.DevNull))
	gitOutput(t, repo, "update-ref", "HEAD", commit)

	t.Setenv("GIT_DIR", repo)
	t.Setenv("TZ", "America/New_York")
	got, stderr, err := runMake(t, "main-tag")
	if err != nil {
		t.Fatalf("%v\n%s", err, stderr)
	}
	if want := module.PseudoVersion("v0", "", time.Date(2026, time.December, 18, 23, 37, 26, 0, time.UTC), commit[:12]); strings.TrimSpace(got) != want {
		t.Errorf("main-tag prints %q, want %q", got, want)
	}
}

func TestTheSignaturesOfABuildOfMainNameCI(t *testing.T) {
	out, stderr, err := runMake(t, "-n", "release-verify-signatures", "RELEASE_WORKFLOW=lodia-io/lodia/.github/workflows/ci.yml", "RELEASE_REF=refs/heads/main")
	if err != nil {
		t.Fatalf("%v\n%s", err, stderr)
	}

	const identity = "--certificate-identity https://github.com/lodia-io/lodia/.github/workflows/ci.yml@refs/heads/main "
	if verified, pinned := strings.Count(out, "cosign verify "), strings.Count(out, "cosign verify "+identity); verified == 0 || pinned != verified {
		t.Errorf("%d of %d calls of cosign verify pin the signer to %s in:\n%s", pinned, verified, identity, out)
	}
}

func gitOutput(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := git(t.Context(), dir, args...)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}
