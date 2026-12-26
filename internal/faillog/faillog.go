// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package faillog writes a step that fails at each pass once, and again where its cause changes.
package faillog

import (
	"context"
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.lodia.io/lodia/internal/apistatus"
)

const (
	// apart is the least time between two lines of one step, whatever their causes.
	apart = time.Minute
	// again is when a cause that stays is written once more.
	again = 10 * time.Minute
)

// Log is what the passes over one object have written of their steps that fail. Its zero value is ready.
type Log struct {
	mu    sync.Mutex
	lines map[string]line
}

type line struct {
	at time.Time
	// why is empty once the step has gone well since.
	why string
}

// Info is for a wait, or for what goes by itself.
// It takes how a step ended, nil included. The message and the values name the step, so none of them differs from pass to pass.
func (l *Log) Info(ctx context.Context, now time.Time, message string, err error, keysAndValues ...any) {
	if l.due(now, fmt.Sprint(message, keysAndValues), err) {
		logf.FromContext(ctx).Info(message, append(keysAndValues, "error", err)...)
	}
}

// Error is Info for what a person has to look at.
func (l *Log) Error(ctx context.Context, now time.Time, message string, err error, keysAndValues ...any) {
	if l.due(now, fmt.Sprint(message, keysAndValues), err) {
		logf.FromContext(ctx).Error(err, message, keysAndValues...)
	}
}

func (l *Log) due(now time.Time, step string, err error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	last, written := l.lines[step]
	if err == nil {
		if written {
			l.lines[step] = line{at: last.at}
		}
		return false
	}
	why, since := apistatus.Why(err), now.Sub(last.at)
	if written && (since < apart || why == last.why && since < again) {
		return false
	}
	if l.lines == nil {
		l.lines = map[string]line{}
	}
	l.lines[step] = line{at: now, why: why}
	return true
}

// Logs are those of a controller's objects. Its zero value is ready.
type Logs struct {
	mu sync.Mutex
	of map[types.NamespacedName]*Log
}

func (l *Logs) Of(key types.NamespacedName) *Log {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.of == nil {
		l.of = map[types.NamespacedName]*Log{}
	}
	if l.of[key] == nil {
		l.of[key] = &Log{}
	}
	return l.of[key]
}

func (l *Logs) Forget(key types.NamespacedName) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.of, key)
}
