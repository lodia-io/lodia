// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package volumewatch

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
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
	logged bytes.Buffer
	loads  chan struct{}
	answer chan bool
}

func newLoop(t *testing.T) *loop {
	l := &loop{t: t, loads: make(chan struct{}), answer: make(chan bool)}
	l.log = slog.New(slog.NewTextHandler(io.MultiWriter(t.Output(), &l.logged), nil))
	return l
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

func (l *loop) loading(what string) {
	l.t.Helper()
	select {
	case <-l.loads:
	case <-time.After(waitFor):
		l.t.Fatalf("no load %s", what)
	}
}

func (l *loop) expect(what string, ok bool) {
	l.t.Helper()
	l.loading(what)
	l.answer <- ok
}

func (l *loop) warned(what string) {
	l.t.Helper()
	n := 0
	for line := range strings.Lines(l.logged.String()) {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, what) {
			n++
		}
	}
	if n != 1 {
		l.t.Errorf("%d warnings say %q, want one", n, what)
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
	watches := 0
	l.start(func(ctx context.Context) {
		run(ctx, "volume", soon, l.log, l.load, func(context.Context) *fsnotify.Watcher {
			watches++
			return w
		})
	})
	l.expect("at the start", false)
	l.expect("after the first failed", false)
	l.expect("after the second failed", true)
	l.expectNone(10*soon, "after a good one, with a watch to wake it")
	send(t, events, fsnotify.Event{})
	l.expect("at an event", false)
	l.loading("after the one at the event failed")
	if watches != 1 {
		t.Errorf("%d watches were made, want one for all the loads", watches)
	}
	l.answer <- true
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
	l.loading("after the error")
	l.warned("events dropped")
	l.answer <- false
	l.expectNone(10*soon, "before the retry is due")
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
	l.loading("without a watch")
	if attempts != 1 {
		t.Errorf("the first load came after %d attempts to watch, want one: a change between the two would be lost", attempts)
	}
	l.answer <- true
	l.expect("a retry later, still without a watch", true)
	l.expect("once there is a watch", true)
	l.expectNone(10*soon, "with a watch and no event")
}

func TestADirectoryThatAppearsLateIsWatchedOnceItExists(t *testing.T) {
	const retry = time.Second
	l := newLoop(t)
	dir := filepath.Join(t.TempDir(), "volume")
	l.start(func(ctx context.Context) { Run(ctx, dir, retry, l.log, l.load) })
	l.loading("before the directory exists")
	l.warned("not watching")
	err := os.Mkdir(dir, 0o700)
	l.answer <- false
	if err != nil {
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
	missing := filepath.Join(t.TempDir(), "volume")
	open := func() int {
		t.Helper()
		files, err := os.ReadDir("/dev/fd")
		if err != nil {
			t.Fatal(err)
		}
		return len(files)
	}
	attempt := func() {
		t.Helper()
		if w := newWatcher(t.Context(), missing, newLoop(t).log); w != nil {
			t.Fatal("a directory that does not exist is watched")
		}
	}
	attempt()
	time.Sleep(soon)
	before := open()
	for range 50 {
		attempt()
	}
	for deadline := time.Now().Add(waitFor); open() > before; time.Sleep(soon) {
		if time.Now().After(deadline) {
			t.Fatalf("%d files are open after 50 attempts, and %d were before them", open(), before)
		}
	}
}
