// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/elliptic"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/sakeys/sakeystest"
)

const runMainEnv = "LODIA_SIGNER_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

func command(ctx context.Context, stderr *strings.Builder, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Env = append(os.Environ(), runMainEnv+"=1")
	cmd.Stderr = stderr
	return cmd
}

func TestAFlagThatIsMissingOrOutOfItsBoundsExitsTwo(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	socket, keys := "--socket="+filepath.Join(missing, "s"), "--keys-dir="+missing
	for _, c := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"no --socket", []string{keys}, 2, "--socket"},
		{"no --keys-dir", []string{socket}, 2, "--keys-dir"},
		{"--max-token-expiration under ten minutes", []string{socket, keys, "--max-token-expiration=9m59s"}, 2, "--max-token-expiration"},
		{"--refresh-hint under a second", []string{socket, keys, "--refresh-hint=999ms"}, 2, "--refresh-hint"},
		{"each bound itself, and a socket that cannot be made", []string{socket, keys, "--max-token-expiration=10m", "--refresh-hint=1s"}, 1, "listen on"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var stderr strings.Builder
			err := command(ctx, &stderr, c.args...).Run()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != c.code || !strings.Contains(stderr.String(), c.want) {
				t.Errorf("it ended with %v, want exit status %d naming %q; it wrote:\n%s", err, c.code, c.want, stderr.String())
			}
		})
	}
}

func TestReadyzAnswers503UntilAKeySetHasLoaded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	probes := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("/tmp", "lodia-signer-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	keys := filepath.Join(dir, "keys")
	if err := os.Mkdir(keys, 0o700); err != nil {
		t.Fatal(err)
	}

	var stderr strings.Builder
	cmd := command(t.Context(), &stderr, "--socket="+filepath.Join(dir, "s"), "--keys-dir="+keys, "--health-probe-bind-address="+probes)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Log(stderr.String())
		}
	})
	status := func(path string) int {
		resp, err := http.Get("http://" + probes + path)
		if err != nil {
			return 0
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	answers := func(path string, want int) {
		t.Helper()
		got := status(path)
		for deadline := time.Now().Add(20 * time.Second); got != want; got = status(path) {
			if time.Now().After(deadline) {
				t.Fatalf("%s answers %d, want %d", path, got, want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	answers("/healthz", http.StatusOK)
	if got := status("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz answers %d before a key set has loaded, want %d", got, http.StatusServiceUnavailable)
	}
	written := filepath.Join(dir, "signing.key")
	if err := os.WriteFile(written, sakeystest.PrivatePEM(t, sakeystest.ECDSAKey(elliptic.P256())), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(written, filepath.Join(keys, "signing.key")); err != nil {
		t.Fatal(err)
	}
	answers("/readyz", http.StatusOK)
}
