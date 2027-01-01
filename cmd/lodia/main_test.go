// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

const runMainEnv = "LODIA_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		version = "v1.2.3"
		main()
		return
	}
	os.Exit(m.Run())
}

func TestTheLogBeginsWithTheVersionAndAnErrorInItHasNoStack(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), runMainEnv+"=1", "KUBECONFIG=/nonexistent")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("a start without its flags ended with %v, want exit status 1; it wrote:\n%s", err, out)
	}
	first, rest, _ := strings.Cut(string(out), "\n")
	if !strings.Contains(first, `"msg":"starting Lodia"`) || !strings.Contains(first, `"version":"v1.2.3"`) {
		t.Errorf("the log begins with %s, want the version", first)
	}
	if !strings.Contains(rest, `"level":"error"`) || strings.Contains(rest, "stacktrace") {
		t.Errorf("a start without its flags wrote %s, want an error and no stack", rest)
	}
	for _, flag := range []string{"--operator-image", "--signer-image", "--exec-image", "--etcd-helper-image", "--etcd-druid-version", "--etcd-druid-namespace", "--etcd-druid-deployment", "--operator-namespace"} {
		if !strings.Contains(rest, strconv.Quote(flag)) {
			t.Errorf("a start without its flags wrote %s, want it to name %s too", rest, flag)
		}
	}
}
