// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

const koTool = `#!/bin/sh
{ printf 'VERSION=%s KO_DOCKER_REPO=%s ko' "$VERSION" "$KO_DOCKER_REPO"; printf ' %s' "$@"; echo; } >> "$CALLS"
cat "$KO_OUT"
`

const stampingKoTool = `#!/bin/sh
for image in lodia lodia-signer lodia-exec lodia-etcd; do
	case "$image" in
	"$NAMES_COMMIT") stamp="$(git rev-parse HEAD)" ;;
	"$NAMES_VERSION") stamp="$VERSION" ;;
	*) stamp="" ;;
	esac
	printf '%s/%s@sha256:%064d\n' "$KO_DOCKER_REPO" "$image" "$(printf '%s' "$stamp" | cksum | cut -d ' ' -f 1)"
done
`

func TestReleaseImagesTakesEachDigestFromTheRepositoryItNames(t *testing.T) {
	const (
		operator = "sha256:" + "1111111111111111111111111111111111111111111111111111111111111111"
		signer   = "sha256:" + "2222222222222222222222222222222222222222222222222222222222222222"
		exec     = "sha256:" + "3333333333333333333333333333333333333333333333333333333333333333"
		helper   = "sha256:" + "4444444444444444444444444444444444444444444444444444444444444444"
		stranger = "sha256:" + "5555555555555555555555555555555555555555555555555555555555555555"

		stale = "stale\n"
		built = "LODIA_IMAGE=ghcr.io/lodia-io/lodia@" + operator + "\n" +
			"SIGNER_IMAGE=ghcr.io/lodia-io/lodia-signer@" + signer + "\n" +
			"EXEC_IMAGE=ghcr.io/lodia-io/lodia-exec@" + exec + "\n" +
			"ETCD_HELPER_IMAGE=ghcr.io/lodia-io/lodia-etcd@" + helper + "\n"
	)
	pushed := func(name, digest string) string { return imageRegistry + "/" + name + "@" + digest }
	tagged := func(name, digest string) string {
		return imageRegistry + "/" + name + ":" + releaseVersion + "@" + digest
	}
	tests := []struct {
		name    string
		printed []string
		want    string
		wantErr string
	}{
		{name: "in the order of the arguments", printed: []string{pushed("lodia", operator), pushed("lodia-signer", signer), pushed("lodia-exec", exec), pushed("lodia-etcd", helper)}, want: built},
		{name: "in another order", printed: []string{pushed("lodia-etcd", helper), pushed("lodia-exec", exec), pushed("lodia", operator), pushed("lodia-signer", signer)}, want: built},
		{name: "in the order of a map, with the tag ko puts on an image it does not push", printed: []string{tagged("lodia-signer", signer), tagged("lodia-exec", exec), tagged("lodia-etcd", helper), tagged("lodia", operator)}, want: built},
		{name: "with a line of another repository", printed: []string{pushed("lodia", operator), pushed("lodia-signer", signer), pushed("lodia-exec", exec), pushed("lodia-etcd", helper), pushed("lodia-other", stranger)}, want: built},
		{name: "without the signer", printed: []string{pushed("lodia", operator), pushed("lodia-exec", exec), pushed("lodia-etcd", helper)}, wantErr: "ko printed [] for ghcr.io/lodia-io/lodia-signer"},
		{name: "without lodia-etcd", printed: []string{pushed("lodia", operator), pushed("lodia-signer", signer), pushed("lodia-exec", exec)}, wantErr: "ko printed [] for ghcr.io/lodia-io/lodia-etcd"},
		{name: "without the operator, beside three repositories that start with its name", printed: []string{pushed("lodia-signer", signer), pushed("lodia-exec", exec), pushed("lodia-etcd", helper)}, wantErr: "ko printed [] for ghcr.io/lodia-io/lodia,"},
		{name: "with lodia-exec twice at two digests", printed: []string{pushed("lodia", operator), pushed("lodia-signer", signer), pushed("lodia-exec", exec), pushed("lodia-exec", stranger), pushed("lodia-etcd", helper)}, wantErr: "for ghcr.io/lodia-io/lodia-exec, want one digest"},
		{name: "with lodia-exec twice at one digest", printed: []string{pushed("lodia", operator), pushed("lodia-signer", signer), pushed("lodia-exec", exec), pushed("lodia-exec", exec), pushed("lodia-etcd", helper)}, wantErr: "for ghcr.io/lodia-io/lodia-exec, want one digest"},
		{name: "with a digest that is not a sha256", printed: []string{pushed("lodia", operator), pushed("lodia-signer", "sha256:abc"), pushed("lodia-exec", exec), pushed("lodia-etcd", helper)}, wantErr: "ko printed [sha256:abc] for ghcr.io/lodia-io/lodia-signer"},
		{name: "with nothing", wantErr: "ko printed [] for ghcr.io/lodia-io/lodia,"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			box := newToolbox(t, map[string]string{"ko": koTool})
			box.write("work/release/images.env", stale)
			box.write("work/release/chart.env", stale)
			out := box.write("ko-out", lines(tt.printed...))

			_, output, err := box.run(0, []string{"KO_OUT=" + out}, "release-images", "TAG="+releaseTag, "KO="+box.tool("ko"))

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(output, tt.wantErr) {
					t.Errorf("want a failure with %q, got %v and %q", tt.wantErr, err, output)
				}
				if box.exists("images.env") {
					t.Errorf("a failed release-images left images.env: %q", box.read(filepath.Join(box.release, "images.env")))
				}
			} else {
				if err != nil {
					t.Fatalf("%v\n%s", err, output)
				}
				if got := box.read(filepath.Join(box.release, "images.env")); got != tt.want {
					t.Errorf("images.env is %q, want %q", got, tt.want)
				}
			}
			if box.exists("chart.env") {
				t.Error("release-images left the chart.env of an earlier run")
			}
		})
	}
}

func TestReleaseImagesBuildsTwoPlatformsTaggedWithTheVersionWithoutItsV(t *testing.T) {
	printed := lines(references[:4]...)
	box := newToolbox(t, map[string]string{"ko": koTool})
	out := box.write("ko-out", printed)
	const build = "ko build --push=%s --base-import-paths --platform=linux/amd64,linux/arm64 --tags=" + releaseVersion + " ./cmd/lodia ./cmd/lodia-signer ./cmd/lodia-exec ./cmd/lodia-etcd"
	for _, tt := range []struct {
		name string
		args []string
		push string
	}{
		{name: "pushing by default", push: "true"},
		{name: "without a push", args: []string{"KO_PUSH=false"}, push: "false"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, output, err := box.run(0, []string{"KO_OUT=" + out}, append([]string{"release-images", "TAG=" + releaseTag, "KO=" + box.tool("ko")}, tt.args...)...)

			want := lines("VERSION=" + releaseTag + " KO_DOCKER_REPO=" + imageRegistry + " " + fmt.Sprintf(build, tt.push))
			if got != want || err != nil {
				t.Errorf("ko was called as %q and the target failed with %v and %q, want %q", got, err, output, want)
			}
		})
	}
}

func TestReleaseDigestsCheckRefusesAnImageThatChangesWithTheCommitOrTheVersion(t *testing.T) {
	for _, tt := range []struct {
		name, stamp, changed string
	}{
		{name: "a signer that names its commit", stamp: "NAMES_COMMIT=lodia-signer", changed: "SIGNER_IMAGE"},
		{name: "a lodia-exec that names its version", stamp: "NAMES_VERSION=lodia-exec", changed: "EXEC_IMAGE"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			box := newToolbox(t, map[string]string{"ko": stampingKoTool})

			_, output, err := box.run(0, []string{tt.stamp}, "release-images", "release-digests-check", "TAG="+releaseTag, "KO="+box.tool("ko"))

			if err == nil || !strings.Contains(output, "\n> "+tt.changed+"=") {
				t.Errorf("want a failure that shows the other digest of %s, got %v and %q", tt.changed, err, output)
			}
		})
	}
}
