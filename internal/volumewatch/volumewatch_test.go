// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package volumewatch

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

const (
	soon    = 10 * time.Millisecond
	waitFor = 10 * time.Second
)

type loop struct {
	t      *testing.T
	log    *slog.Logger
	loads  chan struct{}
	answer chan bool
}

func newLoop(t *testing.T) *loop {
	return &loop{t: t, log: slog.New(slog.NewTextHandler(t.Output(), nil)), loads: make(chan struct{}), answer: make(chan bool)}
}

func (l *loop) load(ctx context.Context) bool {
	select {
	case l.loads <- struct{}{}:
		return <-l.answer
	case <-ctx.Done():
		return false
	}
}

func (l *loop) start(run func(context.Context)) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		run(ctx)
	}()
	l.t.Cleanup(func() {
		cancel()
		<-done
	})
}

func (l *loop) expect(what string, ok bool) {
	l.t.Helper()
	select {
	case <-l.loads:
		l.answer <- ok
	case <-time.After(waitFor):
		l.t.Fatalf("no load %s", what)
	}
}

func (l *loop) expectNone(silence time.Duration, what string) {
	l.t.Helper()
	select {
	case <-l.loads:
		l.answer <- true
		l.t.Fatalf("a load %s", what)
	case <-time.After(silence):
	}
}

func silent(t *testing.T) *fsnotify.Watcher {
	t.Helper()
	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func send[T any](t *testing.T, to chan<- T, v T) {
	t.Helper()
	select {
	case to <- v:
	case <-time.After(waitFor):
		t.Fatal("the loop is not listening")
	}
}

func TestAFailedLoadIsTriedAgainWithoutAnEventUntilItSucceeds(t *testing.T) {
	l := newLoop(t)
	w := silent(t)
	events := make(chan fsnotify.Event)
	w.Events = events
	l.start(func(ctx context.Context) {
		run(ctx, "volume", soon, l.log, l.load, func(context.Context) *fsnotify.Watcher { return w })
	})
	l.expect("at the start", false)
	l.expect("after the first failed", false)
	l.expect("after the second failed", true)
	l.expectNone(10*soon, "after a good one, with a watch to wake it")
	send(t, events, fsnotify.Event{})
	l.expect("at an event", false)
	l.expect("after the one at the event failed", true)
}

func TestAnErrorOfTheWatchLoadsAgainSinceEventsWereDropped(t *testing.T) {
	l := newLoop(t)
	w := silent(t)
	failures := make(chan error)
	w.Errors = failures
	l.start(func(ctx context.Context) {
		run(ctx, "volume", time.Hour, l.log, l.load, func(context.Context) *fsnotify.Watcher { return w })
	})
	l.expect("at the start", true)
	send(t, failures, errors.New("events dropped"))
	l.expect("after the error", true)
}

func TestWithoutAWatchItLoadsAtOnceAndEveryRetryUntilThereIsOne(t *testing.T) {
	l := newLoop(t)
	w := silent(t)
	attempts := 0
	l.start(func(ctx context.Context) {
		run(ctx, "volume", soon, l.log, l.load, func(context.Context) *fsnotify.Watcher {
			if attempts++; attempts < 3 {
				return nil
			}
			return w
		})
	})
	l.expect("without a watch", true)
	l.expect("a retry later, still without a watch", true)
	l.expect("once there is a watch", true)
	l.expectNone(10*soon, "with a watch and no event")
}

func TestADirectoryThatAppearsLateIsWatchedOnceItExists(t *testing.T) {
	const retry = time.Second
	l := newLoop(t)
	dir := filepath.Join(t.TempDir(), "volume")
	l.start(func(ctx context.Context) { Run(ctx, dir, retry, l.log, l.load) })
	l.expect("before the directory exists", false)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	l.expect("once it exists", true)
	l.expectNone(2*retry, "without a change")
	if err := os.WriteFile(filepath.Join(dir, "new"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	l.expect("at a change", true)
}

func TestAnAttemptThatCannotWatchLeavesNothingOpen(t *testing.T) {
	const attempts = 50
	missing := filepath.Join(t.TempDir(), "volume")
	open := func() int {
		t.Helper()
		files, err := os.ReadDir("/dev/fd")
		if err != nil {
			t.Fatal(err)
		}
		return len(files)
	}
	before := open()
	for range attempts {
		if w := newWatcher(t.Context(), missing, newLoop(t).log); w != nil {
			t.Fatal("a directory that does not exist is watched")
		}
	}
	if after := open(); after-before >= attempts {
		t.Errorf("%d files are open after %d attempts, and %d were before them", after, attempts, before)
	}
}
