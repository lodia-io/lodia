// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package rehearsal restores a copy of a tenant's etcd in a Job and says whether it came back
// (docs/decisions/rehearse-a-restore.md).
package rehearsal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"
	"unicode/utf8"
)

// The ends of the program, which the Job's pod failure policy and its answer read.
const (
	exitNoAnswer = 1
	exitFailed   = 3
	exitNoStart  = 4
)

// maxWords stays below the 4,096 bytes that the kubelet keeps of a termination message
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/kubelet/container/runtime.go#L826-L828).
const maxWords = 4000

const usage = "usage: lodia rehearse install <path> | fetch --data <dir> --for <duration> -- <command...> | " +
	"check --data <dir> --quota <bytes> --mark-key <key> --mark-value <value> [--live <endpoint> --cacert <file> --cert <file> --key <file>] [--restore-cleanup]"

type program struct {
	stdout, stderr io.Writer
	terminationLog string
	etcd           string
	// The copy's etcd listens on these, the flags of copyEtcdServer in internal/controller/workloads.
	client, peer, metrics string
	every                 time.Duration
	startWithin           time.Duration
}

// Command is `lodia rehearse`, which runs in the containers of a rehearsal's Job, and returns its exit code.
func Command(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	return program{
		stdout:         os.Stdout,
		stderr:         os.Stderr,
		terminationLog: "/dev/termination-log",
		etcd:           "etcd",
		client:         "http://127.0.0.1:2379",
		peer:           "http://127.0.0.1:2380",
		metrics:        "http://127.0.0.1:2381",
		every:          30 * time.Second,
		startWithin:    5 * time.Minute,
	}.run(ctx, args)
}

func (p program) run(ctx context.Context, args []string) int {
	if len(args) == 0 {
		return p.end(exitNoAnswer, usage)
	}
	switch args[0] {
	case "install":
		if len(args) != 2 {
			return p.end(exitNoAnswer, usage)
		}
		if err := install(args[1]); err != nil {
			return p.end(exitNoAnswer, err.Error())
		}
		return 0
	case "fetch":
		return p.end(p.fetch(ctx, args[1:]))
	case "check":
		return p.end(p.check(ctx, args[1:]))
	}
	return p.end(exitNoAnswer, usage)
}

// end writes the words where the kubelet takes them as the container's termination message.
func (p program) end(code int, words string) int {
	_, _ = fmt.Fprintln(p.stdout, words)
	if len(words) > maxWords {
		cut := maxWords
		for cut > 0 && !utf8.RuneStart(words[cut]) {
			cut--
		}
		words = words[:cut]
	}
	if err := os.WriteFile(p.terminationLog, []byte(words), 0o600); err != nil {
		_, _ = fmt.Fprintf(p.stderr, "write the termination message: %v\n", err)
	}
	return code
}

// install copies the running binary to where the containers of the other images run it.
func install(path string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	in, err := os.Open(self)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755) //nolint:gosec // G302: the copy is a program that the other containers run
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}
