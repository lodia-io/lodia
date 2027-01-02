// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package storetest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

var metadataRequests atomic.Int64

// Run runs a package's tests out of reach of every identity of the machine, and fails them on a request to the instance's metadata.
func Run(m *testing.M) int {
	home, err := os.MkdirTemp("", "objectstore-home-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(home) }()
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if slices.ContainsFunc([]string{"AWS_", "GOOGLE_", "GCE_", "STORAGE_EMULATOR_HOST"}, func(prefix string) bool { return strings.HasPrefix(name, prefix) }) {
			if err := os.Unsetenv(name); err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
		}
	}
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		metadataRequests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer metadata.Close()
	for name, value := range map[string]string{
		"HOME":                              home,
		"XDG_CONFIG_HOME":                   home,
		"AWS_CONFIG_FILE":                   filepath.Join(home, "no-config"),
		"AWS_SHARED_CREDENTIALS_FILE":       filepath.Join(home, "no-credentials"),
		"AWS_EC2_METADATA_SERVICE_ENDPOINT": metadata.URL,
		"GCE_METADATA_HOST":                 strings.TrimPrefix(metadata.URL, "http://"),
	} {
		if err := os.Setenv(name, value); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	code := m.Run()
	if n := metadataRequests.Load(); n > 0 {
		fmt.Fprintf(os.Stderr, "%d requests reached the instance metadata service\n", n)
		return 1
	}
	return code
}

// Clean fails the test during which a request reaches the instance's metadata, where Run only fails them all.
func Clean(t testing.TB) {
	t.Helper()
	before := metadataRequests.Load()
	t.Cleanup(func() {
		if n := metadataRequests.Load() - before; n > 0 {
			t.Errorf("%d requests reached the instance metadata service", n)
		}
	})
}
