// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package volumewatch loads a directory that the kubelet mounts, and loads it again at each change.
package volumewatch

import (
	"context"
	"log/slog"
	"time"

	"github.com/fsnotify/fsnotify"
)

const Retry = 5 * time.Second

// Run loads dir at once, also where no watch can be made, and then every retry: the node may have no inotify instance left.
// load says whether the content of dir is the one in use.
func Run(ctx context.Context, dir string, retry time.Duration, log *slog.Logger, load func(context.Context) bool) {
	run(ctx, dir, retry, log, load, func(ctx context.Context) *fsnotify.Watcher { return newWatcher(ctx, dir, log) })
}

func run(ctx context.Context, dir string, retry time.Duration, log *slog.Logger, load func(context.Context) bool, newWatcher func(context.Context) *fsnotify.Watcher) {
	var w *fsnotify.Watcher
	defer func() {
		if w != nil {
			_ = w.Close()
		}
	}()
	for {
		if w == nil {
			w = newWatcher(ctx)
		}
		ok := load(ctx)

		var events chan fsnotify.Event
		var errs chan error
		var again <-chan time.Time
		if w != nil {
			events, errs = w.Events, w.Errors
		}
		// After a failed load no event may follow: the kubelet's swap is over.
		if w == nil || !ok {
			again = time.After(retry)
		}
		select {
		case <-ctx.Done():
			return
		case <-events:
		// inotify reports an error when it has dropped events.
		case err := <-errs:
			log.WarnContext(ctx, "watch failed, reloading", "dir", dir, "error", err)
		case <-again:
		}
	}
}

func newWatcher(ctx context.Context, dir string, log *slog.Logger) *fsnotify.Watcher {
	w, err := fsnotify.NewWatcher()
	if err == nil {
		if err = w.Add(dir); err == nil {
			return w
		}
		_ = w.Close()
	}
	log.WarnContext(ctx, "not watching, retrying", "dir", dir, "error", err)
	return nil
}
