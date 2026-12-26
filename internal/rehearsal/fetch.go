// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/duration"
)

// restoringLine shows that the store answered and listed a full snapshot: etcdbrctl writes it once it has the set, before it fetches it
// (etcd-backup-restore@v0.46.0 pkg/snapshot/restorer/restorer.go#L190, cmd/miscellaneous.go#L45-L59).
const restoringLine = "Restoring from base snapshot"

const stopWithin = 10 * time.Second

// fetch runs a restore until it leaves data, and says why when none does.
// etcdbrctl ends with 0 for a store that holds no full snapshot, and with 1 for a broken one as for a store that is away
// (etcd-backup-restore@v0.46.0 cmd/restore.go#L33-L45).
func (p program) fetch(ctx context.Context, args []string) (int, string) {
	flags := flag.NewFlagSet("fetch", flag.ContinueOnError)
	flags.SetOutput(p.stderr)
	data := flags.String("data", "", "the directory that the command restores into")
	window := flags.Duration("for", 10*time.Minute, "how long to try")
	if err := flags.Parse(args); err != nil || *data == "" || flags.NArg() == 0 {
		return exitNoAnswer, usage
	}
	start := time.Now()
	var runs, empty, broken int
	var last string
	for {
		if err := os.RemoveAll(*data); err != nil {
			return exitNoAnswer, fmt.Sprintf("empty %s: %v", *data, err)
		}
		out := &lines{}
		err := p.restore(ctx, flags.Args(), out)
		restored, readErr := filled(*data)
		if readErr != nil {
			return exitNoAnswer, readErr.Error()
		}
		runs++
		switch {
		case err == nil && restored:
			return 0, fmt.Sprintf("restored on try %d, %s after the first", runs, duration.HumanDuration(time.Since(start)))
		case err == nil:
			empty++
			last = "it ended with 0 and restored nothing"
		case ctx.Err() == nil && killed(err):
			return exitNoAnswer, fmt.Sprintf("try %d ended with %v, which says nothing of the copy: %s", runs, err, out.fatal())
		default:
			last = fmt.Sprintf("%v: %s", err, out.fatal())
			// A disk that filled up says nothing of the set: a write can fail before the kubelet, which looks every 10 s, evicts the pod
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/kubelet/kubelet.go#L197).
			if out.restoring && !out.noSpace {
				broken++
			}
		}
		if ctx.Err() != nil {
			return exitNoAnswer, fmt.Sprintf("stopped after %d tries; the last: %s", runs, last)
		}
		// Two tries at least, so that one slow restore that meets one dropped connection fails nothing.
		if runs >= 2 && time.Since(start)+p.every > *window {
			break
		}
		select {
		case <-ctx.Done():
			return exitNoAnswer, fmt.Sprintf("stopped after %d tries; the last: %s", runs, last)
		case <-time.After(p.every):
		}
	}
	took := duration.HumanDuration(time.Since(start))
	switch {
	case empty == runs:
		return exitFailed, fmt.Sprintf("nothing is saved there: each of %d tries in %s ended with 0 and restored nothing", runs, took)
	case broken == runs:
		return exitFailed, fmt.Sprintf("each of %d tries in %s found the snapshots and failed to restore them; the last: %s", runs, took, last)
	}
	return exitNoAnswer, fmt.Sprintf("%d tries in %s restored nothing; the last: %s", runs, took, last)
}

func (p program) restore(ctx context.Context, command []string, out *lines) error {
	cmd := exec.CommandContext(ctx, command[0], command[1:]...) //nolint:gosec // G204: the command that the Job renders
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = stopWithin
	cmd.Stdout, cmd.Stderr = io.MultiWriter(p.stdout, out), io.MultiWriter(p.stderr, out)
	return cmd.Run()
}

// killed says that a signal ended a command, which Lodia sends only once its context is done.
// Any other may be a kill for memory of that one process, with the kubelet's singleProcessOOMKill or on cgroup v1
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/kubelet/config/v1beta1/types.go#L422-L430).
func killed(err error) bool {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return false
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	return ok && status.Signaled()
}

func filled(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s: %w", dir, err)
	}
	return len(entries) > 0, nil
}

// maxLine bounds what lines keeps of one line, since a command can write any amount without a newline.
const maxLine = 64 << 10

// lines keeps what fetch needs of a command's output: whether a line said that it restores or that the disk is full, the last fatal line, and the last line.
type lines struct {
	mu        sync.Mutex
	partial   []byte
	restoring bool
	noSpace   bool
	last      string
	lastFatal string
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for rest := p; len(rest) > 0; {
		end := bytes.IndexByte(rest, '\n')
		if end < 0 {
			l.partial = append(l.partial, rest[:min(len(rest), max(0, maxLine-len(l.partial)))]...)
			break
		}
		l.partial = append(l.partial, rest[:min(end, max(0, maxLine-len(l.partial)))]...)
		l.line(string(l.partial))
		l.partial, rest = l.partial[:0], rest[end+1:]
	}
	return len(p), nil
}

func (l *lines) line(line string) {
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	l.last = line
	l.restoring = l.restoring || strings.Contains(line, restoringLine)
	l.noSpace = l.noSpace || strings.Contains(line, syscall.ENOSPC.Error())
	// logrus writes the level so, and a Go panic starts so.
	if strings.Contains(line, "level=fatal") || strings.HasPrefix(line, "panic:") {
		l.lastFatal = line
	}
}

func (l *lines) fatal() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.partial) > 0 {
		l.line(string(l.partial))
		l.partial = l.partial[:0]
	}
	return cmp.Or(l.lastFatal, l.last, "no output")
}
