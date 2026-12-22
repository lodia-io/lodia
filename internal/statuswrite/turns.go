// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package statuswrite

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// keptFor is longer than a cache that works is behind.
const keptFor = 10 * time.Second

// turns has the writers of one object go one after another: one event wakes several of them, and the lock would refuse all but the first.
// Nothing rests on a turn, so a writer that waits too long goes on without one.
type turns struct {
	mu    sync.Mutex
	lines map[types.UID]*line
	// left holds what the last write of an object left, for the next one: the cache shows that only later.
	left *cache.Expiring
}

type line struct {
	turn chan struct{}
	// writers hold the turn or await it, and the last to leave takes the line away.
	writers int
}

// writing is the process's, since every controller builds its Writer anew for each write.
var writing = turns{lines: map[types.UID]*line{}, left: cache.NewExpiring()}

// take returns what gives the turn back.
func (t *turns) take(ctx context.Context, uid types.UID) func() {
	l := t.join(uid)
	select {
	case l.turn <- struct{}{}:
		return func() {
			<-l.turn
			t.leave(uid)
		}
	case <-ctx.Done():
	case <-time.After(writeTimeout):
	}
	t.leave(uid)
	return func() {}
}

func (t *turns) keep(written client.Object) {
	kept := written.DeepCopyObject().(client.Object)
	kept.SetManagedFields(nil)
	t.left.Set(kept.GetUID(), kept, keptFor)
}

// last returns a copy, since a caller goes on to change what Write gave it, and nil where nothing is kept.
func (t *turns) last(uid types.UID) client.Object {
	kept, ok := t.left.Get(uid)
	if !ok {
		return nil
	}
	return kept.(client.Object).DeepCopyObject().(client.Object)
}

func (t *turns) join(uid types.UID) *line {
	t.mu.Lock()
	defer t.mu.Unlock()
	l, ok := t.lines[uid]
	if !ok {
		l = &line{turn: make(chan struct{}, 1)}
		t.lines[uid] = l
	}
	l.writers++
	return l
}

func (t *turns) leave(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	l := t.lines[uid]
	if l.writers--; l.writers == 0 {
		delete(t.lines, uid)
	}
}
