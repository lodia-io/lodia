// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"os"
	"slices"
	"strings"
)

func koEnvironment(cluster, version string) []string {
	// ko refuses --platform beside one of these, even set empty
	// (https://github.com/google/ko/blob/v0.19.1/pkg/commands/resolver.go#L79-L85).
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == "GOOS" || name == "GOARCH" || name == "GOARM"
	})
	return append(env, "KO_DOCKER_REPO=kind.local", "KIND_CLUSTER_NAME="+cluster, "VERSION="+version)
}
