// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"
)

const (
	signingCosign = `#!/bin/sh
for reference; do :; done
case "$1" in
verify) grep -qxF "$3 $reference" "$SIGNATURES" ;;
sign) echo "$*" >> "$CALLS"; [ "$reference" != "$REFUSED" ] ;;
esac
`
	indexCrane = `#!/bin/sh
cat "$INDEX"
`
)

func TestAnImageIsSignedOnceByOneIdentity(t *testing.T) {
	const (
		workflows = "https://github.com/lodia-io/lodia/.github/workflows/"
		index     = `{"manifests":[{"digest":"sha256:amd64"},{"digest":"sha256:arm64"}]}`
	)
	release := []string{"TAG=" + releaseTag}
	ofMain := []string{"TAG=v0.0.0-20261225100000-aaaaaaaaaaaa", "RELEASE_WORKFLOW=lodia-io/lodia/.github/workflows/ci.yml", "RELEASE_REF=refs/heads/main"}
	images, chart := references[:3], "sign --yes "+references[3]
	repository, _, _ := strings.Cut(images[1], "@")
	var signed, all []string
	for _, image := range images {
		name, _, _ := strings.Cut(image, "@")
		signed = append(signed, image, name+"@sha256:amd64", name+"@sha256:arm64")
		all = append(all, "sign --yes --recursive "+image)
	}
	again := all[1]
	all = append(all, chart)

	for _, tt := range []struct {
		name     string
		as       []string
		index    string
		unsigned string
		refused  string
		want     []string
		fails    bool
	}{
		{name: "images that main has signed, as main", as: ofMain, index: index, want: []string{chart}},
		{name: "images that main has signed, as a release", as: release, index: index, want: all},
		{name: "an index without a signature", as: ofMain, index: index, unsigned: images[1], want: []string{again, chart}},
		{name: "a first platform without a signature", as: ofMain, index: index, unsigned: repository + "@sha256:amd64", want: []string{again, chart}},
		{name: "a last platform without a signature", as: ofMain, index: index, unsigned: repository + "@sha256:arm64", want: []string{again, chart}},
		{name: "indexes that the registry does not give", as: ofMain, want: all},
		{name: "an index without a signature that the registry refuses", as: ofMain, index: index, unsigned: images[1], refused: images[1], want: []string{again}, fails: true},
		{name: "a chart whose signature the registry refuses", as: ofMain, index: index, refused: references[3], want: []string{chart}, fails: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			box := newToolbox(t, map[string]string{"cosign": signingCosign, "crane": indexCrane})
			var signatures []string
			for _, reference := range signed {
				if reference != tt.unsigned {
					signatures = append(signatures, workflows+"ci.yml@refs/heads/main "+reference)
				}
			}
			env := []string{"SIGNATURES=" + box.write("signatures", lines(signatures...)), "INDEX=" + box.write("index", tt.index), "REFUSED=" + tt.refused}

			got, output, err := box.run(0, env, append([]string{"release-sign", "CRANE=" + box.tool("crane")}, tt.as...)...)

			if got != lines(tt.want...) || (err != nil) != tt.fails {
				t.Errorf("cosign ran %q and make ended with %v, want %q and a failure %t:\n%s", got, err, lines(tt.want...), tt.fails, output)
			}
		})
	}
}
