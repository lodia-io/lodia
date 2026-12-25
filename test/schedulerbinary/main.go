// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command schedulerbinary builds kube-scheduler from each module of test/schedulerconfig, unless the binary there has the module's versions already, and prints the directory.
// It refuses to build a module that go mod tidy would change.
// The tests get it from make test in LODIA_KUBE_SCHEDULER_DIR.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"

	"go.lodia.io/lodia/internal/schedulerbinary"
	"go.lodia.io/lodia/internal/versions"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: schedulerbinary <directory>")
		os.Exit(2)
	}
	dir, err := run(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "schedulerbinary:", err)
		os.Exit(1)
	}
	fmt.Println(dir)
}

func run(out string) (string, error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	dir, err := filepath.Abs(out)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil { //nolint:gosec // G703: the directory is this program's argument, which make test gives it
		return "", err
	}
	for _, minor := range versions.Minors() {
		module := filepath.Join("test", "schedulerconfig", minor)
		mod, err := os.ReadFile(filepath.Join(module, "go.mod"))
		if err != nil {
			return "", err
		}
		binary := schedulerbinary.Path(dir, minor)
		if mismatch, err := schedulerbinary.Mismatch(binary, mod); err == nil && mismatch == "" {
			continue
		}
		fmt.Fprintln(os.Stderr, "schedulerbinary: building kube-scheduler of", module)
		if err := build(ctx, module, binary); err != nil {
			return "", fmt.Errorf("build kube-scheduler of %s: %w", module, err)
		}
		mismatch, err := schedulerbinary.Mismatch(binary, mod)
		if err != nil {
			return "", err
		}
		if mismatch != "" {
			return "", fmt.Errorf("kube-scheduler of %s names %s", module, mismatch)
		}
	}
	return dir, nil
}

func build(ctx context.Context, module, binary string) (err error) {
	caches, err := os.MkdirTemp("", "schedulerbinary-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(caches)) }()
	for _, cmd := range []*exec.Cmd{
		exec.CommandContext(ctx, "go", "mod", "tidy", "-diff", "-modcacherw"),
		exec.CommandContext(ctx, "go", "build", "-modcacherw", "-o", binary, "k8s.io/kubernetes/cmd/kube-scheduler"), //nolint:gosec // G204: the binary is in the directory this program is given, which make test gives it
	} {
		cmd.Dir = module
		// In caches of its own, which are removed before the next build, so that the minors of Kubernetes never fill those that all other builds share.
		cmd.Env = append(os.Environ(), "GOCACHE="+filepath.Join(caches, "build"), "GOMODCACHE="+filepath.Join(caches, "mod"))
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("%s: %w", cmd, err)
		}
	}
	return nil
}
