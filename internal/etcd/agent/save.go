// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
)

const (
	// stall is how long a save may wait for a byte of etcd's. The store's handle has the same patience with the store.
	stall = 30 * time.Second
	limit = time.Hour
	// guardEvery is four questions a second: beside a slow store a busy etcd fills its quota within seconds.
	guardEvery = 250 * time.Millisecond
)

var (
	errStalled = says("the save was given up: etcd sent no byte of its database for 30 seconds")
	errTooLong = says("the save was given up: it took longer than an hour")
	errUnseen  = says("the save was given up: etcd left two questions in a row unanswered, so nobody saw how its file grew")
	errFile    = says("the save was given up: etcd's file grew meanwhile by more than half of what its quota had left")
	errInUse   = says("the save was given up: what etcd holds grew meanwhile by more than half of what its quota had left")
	errBehind  = says("etcd is behind this cluster's newest save: its volume was put back, and nothing is saved until etcd has passed that save's revision or the newer saves are taken away")
)

// save makes one save for v's cluster, and r is the request that asked for it, if one did.
func (a *Agent) save(run context.Context, v view, cause objectstore.Cause, r *request) error {
	var beside sync.WaitGroup
	defer beside.Wait()
	ctx, giveUp := context.WithCancelCause(run)
	defer giveUp(nil)
	err := a.send(ctx, giveUp, &beside, v, cause, r)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state.saving = nil
	if r != nil {
		r.saving = false
	}
	if reason := context.Cause(ctx); err != nil && reason != nil {
		return reason
	}
	return err
}

func (a *Agent) send(ctx context.Context, giveUp context.CancelCauseFunc, beside *sync.WaitGroup, v view, cause objectstore.Cause, r *request) error {
	begun := a.now()
	var awaits atomic.Pointer[time.Time]
	beside.Go(a.guarded(func() { a.watch(ctx, giveUp, begun, &awaits) }))

	b, err := a.cfg.Store.open()
	if err != nil {
		return err
	}
	before, err := a.member.status(ctx)
	if err != nil {
		return says("etcd does not say how it stands: " + etcdSays(err))
	}
	if a.waits(before) {
		return errAside
	}
	// What the save holds was written before this moment.
	moment := a.wall().Truncate(time.Second)
	at, err := a.member.quorum(ctx)
	if err != nil {
		return says("etcd answers no read through its quorum: " + etcdSays(err))
	}
	if at.cluster != v.cluster {
		return errAside
	}
	newest, moved, err := a.newest(ctx, b, v, at)
	if err != nil {
		return err
	}
	if cause == objectstore.CausePeriod && !moved {
		return a.stays(v, moment)
	}
	if at.revision < newest {
		return errBehind
	}

	save := objectstore.Save{Cluster: at.cluster, Revision: at.revision, Time: moment, Member: at.member, Cause: cause}
	if !a.begins(v, save, r) {
		return errAside
	}
	beside.Go(a.guarded(func() { a.guard(ctx, giveUp, before) }))
	awaits.Store(new(a.now()))
	stream, err := a.member.snapshot(ctx)
	if err != nil {
		return says("etcd gives no snapshot: " + etcdSays(err))
	}
	from := &snapshot{now: a.now, stream: stream, awaits: &awaits}
	err = from.begin()
	awaits.Store(nil)
	if err != nil {
		return err
	}
	size := from.database + sha256.Size
	body, err := pack(from, size)
	if err != nil {
		return err
	}
	key := save.Key()
	err = b.Put(ctx, key, body)
	if err != nil {
		a.left = append(a.left, leftover{key: key, seen: a.now(), stands: true})
		if !errors.Is(err, objectstore.ErrOutcomeUnknown) {
			return steady(b.says(err), key)
		}
	}
	saves, sizes, unlisted := b.saves(ctx, v.cluster)
	switch held, listed := sizes[key]; {
	case unlisted == nil && listed && held == body.sent:
	case err != nil:
		return steady(b.says(err), key)
	case unlisted != nil:
		return says("the store does not show what it took: " + unlisted.Error())
	default:
		return says("the store took the save and does not list it with the size that was sent")
	}
	a.saved(v, saves, moment, etcdpage.Saved{
		Object: key, Revision: save.Revision, Time: save.Time, Cause: string(cause),
		SHA256: hex.EncodeToString(from.seal), Bytes: size, Version: from.version,
	}, a.now().Sub(begun), r)
	return nil
}

// steady takes the save's name out of a failure, which differs with each try.
func steady(err error, key string) error {
	return says(strings.ReplaceAll(err.Error(), key, "the save"))
}

// waits keeps on the page whether the member has named no storage version yet.
// etcd writes it some seconds after a cluster's start, and a snapshot without it says nothing of which etcd can read it
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L2242-L2258).
func (a *Agent) waits(answer *etcdserverpb.StatusResponse) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state.waits = ""
	if answer.GetStorageVersion() == "" {
		a.state.waits = "etcd has not named its storage version yet, which it does some seconds after a cluster's start"
	}
	return a.state.waits != ""
}

// newest is the revision of the cluster's newest save, and whether etcd's differs from it.
// Where etcd is behind it the directory is read again, since a person may have taken the newer saves away.
func (a *Agent) newest(ctx context.Context, b *bucket, v view, at stand) (revision int64, moved bool, err error) {
	known := func() (int64, bool) {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.state.view != v || a.state.known == nil {
			return 0, false
		}
		save, ok := a.state.known.newest()
		return save.Revision, ok
	}
	revision, ok := known()
	if ok && at.revision < revision {
		saves, _, err := b.saves(ctx, v.cluster)
		if err != nil {
			return 0, false, err
		}
		a.remember(v, saves)
		revision, ok = known()
	}
	return revision, !ok || at.revision != revision, nil
}

func (a *Agent) stays(v view, moment time.Time) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.view != v || a.state.known == nil {
		return errAside
	}
	a.state.known.current = moment
	return nil
}

func (a *Agent) begins(v view, save objectstore.Save, r *request) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.view != v {
		return false
	}
	a.state.saving = &etcdpage.Saving{Revision: save.Revision, Cause: string(save.Cause), Since: a.wall().Truncate(time.Second)}
	if r != nil {
		a.state.saving.ID, r.saving = r.id, true
	}
	return true
}

func (a *Agent) saved(v view, saves []objectstore.Save, moment time.Time, made etcdpage.Saved, took time.Duration, r *request) {
	a.log.Info("saved", "object", made.Object, "bytes", made.Bytes, "took", took.String())
	a.remember(v, saves)
	a.tidied = time.Time{}
	a.mu.Lock()
	defer a.mu.Unlock()
	s := &a.state
	made.Took = float64(took.Milliseconds()) / 1000
	s.last, s.took, s.failed.save = made, took, failure{}
	if s.view == v && s.known != nil {
		s.known.current = moment
	}
	if r != nil {
		r.done, r.ended = made.Object, a.now()
	}
}

func (a *Agent) watch(ctx context.Context, giveUp context.CancelCauseFunc, begun time.Time, awaits *atomic.Pointer[time.Time]) {
	each(ctx, 100*time.Millisecond, func() {
		now := a.now()
		if since := awaits.Load(); since != nil && now.Sub(*since) >= stall {
			giveUp(errStalled)
		}
		if now.Sub(begun) >= limit {
			giveUp(errTooLong)
		}
	})
}

// guard watches etcd while a save is open.
// The pages that etcd frees meanwhile it cannot use again, so its file grows, and the file counts against the quota
// (https://github.com/etcd-io/bbolt/blob/v1.5.1/README.md?plain=1#L849-L850).
func (a *Agent) guard(ctx context.Context, giveUp context.CancelCauseFunc, before *etcdserverpb.StatusResponse) {
	quota := before.GetDbSizeQuota()
	grew := func(was, is int64) bool { return is-was > (quota-was)/2 }
	missed := 0
	each(ctx, guardEvery, func() {
		answer, err := a.member.status(ctx)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			if missed++; missed == 2 {
				giveUp(errUnseen)
			}
		default:
			missed = 0
			switch {
			case before.GetDbSize() >= quota:
			case grew(before.GetDbSize(), answer.GetDbSize()):
				giveUp(errFile)
			case grew(before.GetDbSizeInUse(), answer.GetDbSizeInUse()):
				giveUp(errInUse)
			}
		}
	})
}
