// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os/exec"
	"strconv"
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

func TestOnlyAPushToMainPublishesABuild(t *testing.T) {
	w := readWorkflow(t, ciWorkflow)

	if diff := cmp.Diff(map[string]any{"pull_request": nil, "push": map[string]any{"branches": []any{"main"}}}, w.On); diff != "" {
		t.Errorf("the triggers (-want +got):\n%s", diff)
	}
	if got, want := w.Jobs[publishJob].If, "github.event_name == 'push'"; got != want {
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
	var got []string
	for _, s := range readWorkflow(t, ciWorkflow).Jobs[publishJob].Steps {
		if s.If != nil || s.ContinueOnError != nil {
			t.Errorf("the step %q has an if or a continue-on-error, so a failed step may not stop the job", s.Name)
		}
		if s.Run != "" {
			got = append(got, s.Run)
		}
	}

	if diff := cmp.Diff([]string{
		`echo "TAG=$(make --no-print-directory main-tag)" >> "$GITHUB_ENV"`,
		stepNamed(t, login).Run,
		`make release-images TAG="$TAG"`,
		`make release-chart TAG="$TAG" HELM_PUSH=true CHART_REGISTRY=ghcr.io/lodia-io/charts-dev`,
		stepNamed(t, pull).Run,
		stepNamed(t, sign).Run,
		`DOCKER_CONFIG="$(mktemp -d)" make release-verify-signatures RELEASE_WORKFLOW=lodia-io/lodia/.github/workflows/ci.yml RELEASE_REF=refs/heads/main`,
	}, got); diff != "" {
		t.Errorf("what the job runs (-want +got):\n%s", diff)
	}
}

func TestABuildOfMainHasThePseudoVersionThatGoGivesItsCommit(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "git", "-C", root, "log", "-1", "--format=%ct %H").Output()
	if err != nil {
		t.Fatal(err)
	}
	stamp, commit, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	seconds, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		t.Fatal(err)
	}

	got, stderr, err := runMakeEnv(t, []string{"TZ=America/New_York"}, "main-tag")
	if err != nil {
		t.Fatalf("%v\n%s", err, stderr)
	}
	if want := module.PseudoVersion("v0", "", time.Unix(seconds, 0).UTC(), commit[:12]); strings.TrimSpace(got) != want {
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
