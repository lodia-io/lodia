// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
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
	stall      = 30 * time.Second
	limit      = time.Hour
	watchEvery = 100 * time.Millisecond
	// guardEvery is four questions a second: beside a slow store a busy etcd fills its quota within seconds.
	guardEvery = 250 * time.Millisecond
)

var (
	errStalled = says("the save was given up: etcd sent no byte of its database for 30 seconds")
	errTooLong = says("the save was given up: it took longer than an hour")
	errUnseen  = says("the save was given up: etcd left two questions in a row unanswered, so nobody saw how its file grew")
	errFile    = says("the save was given up: etcd's file grew meanwhile by more than half of what its quota had left")
	errInUse   = says("the save was given up: what etcd holds grew meanwhile by more than half of what its quota had left")
	errUnnamed = &worded{words: "etcd's snapshot names no storage version yet, which etcd writes some seconds after a cluster's start", cause: errAside}
	errBehind  = says("etcd is behind this cluster's newest save: its volume was put back, and nothing is saved until etcd has passed that save's revision or the newer saves are taken away")
)

// save makes one save for v's cluster, and r is the request that asked for it, if one did.
func (a *Agent) save(ctx context.Context, v view, cause objectstore.Cause, r *request) error {
	err := a.within(ctx, limit, errTooLong, func(ctx context.Context, giveUp context.CancelCauseFunc) error {
		return a.send(ctx, giveUp, v, cause, r)
	})
	a.mu.Lock()
	defer a.mu.Unlock()
	a.state.saving, a.state.waits = nil, ""
	if errors.Is(err, errUnnamed) && a.state.view == v {
		a.state.waits = errUnnamed.words
	}
	if r != nil {
		r.saving = false
		if r.open() && !a.state.view.leads {
			a.state.requests = slices.DeleteFunc(a.state.requests, func(other *request) bool { return other == r })
		}
	}
	return err
}

func (a *Agent) send(ctx context.Context, giveUp context.CancelCauseFunc, v view, cause objectstore.Cause, r *request) error {
	begun := a.now()
	b, err := a.cfg.Store.open()
	if err != nil {
		return err
	}
	before, err := a.member.status(ctx)
	if err != nil {
		return says("etcd does not say how it stands: " + etcdSays(err))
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
		a.stays(v, moment)
		return errAside
	}
	if at.revision < newest {
		return errBehind
	}

	save := objectstore.Save{Cluster: at.cluster, Revision: at.revision, Time: moment, Member: at.member, Cause: cause}
	if !a.begins(v, save, r) {
		return errAside
	}
	var beside sync.WaitGroup
	defer beside.Wait()
	open, letGo := context.WithCancel(ctx)
	defer letGo()
	var awaits atomic.Pointer[time.Time]
	beside.Go(a.guarded(func() { a.watch(open, giveUp, &awaits) }))
	beside.Go(a.guarded(func() { a.guard(open, giveUp, before) }))
	awaits.Store(new(a.now()))
	stream, err := a.member.snapshot(open)
	if err != nil {
		return says("etcd gives no snapshot: " + etcdSays(err))
	}
	from := &snapshot{now: a.now, stream: stream, letGo: letGo, awaits: &awaits}
	err = from.begin()
	awaits.Store(nil)
	if err != nil {
		return err
	}
	if from.version == "" {
		// Nothing would say which etcd can read the save. The member's status says 3.5.0 meanwhile
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/schema/schema.go#L92-L108).
		return errUnnamed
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
		a.unmade[key] = nowhere
		if !errors.Is(err, objectstore.ErrOutcomeUnknown) {
			return steady(storeSays(err), key)
		}
		// The doubt is of the last request alone, so that everything was sent.
		a.unmade[key] = body.sent
	}
	saves, sizes, unlisted := a.saves(ctx, b, v.cluster)
	switch held, listed := sizes[key]; {
	case unlisted == nil && listed && held == body.sent:
	case err != nil:
		return steady(storeSays(err), key)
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

// newest is the revision of the cluster's newest save, and whether etcd's differs from it.
// The directory is read again where etcd is behind it, since a person may have taken the newer saves away, and after a save whose Put failed.
// Until a store then lists, it gets no other save: none would count, uploads that nobody sees would fill it, and their names pile up in unmade.
func (a *Agent) newest(ctx context.Context, b *bucket, v view, at stand) (revision int64, moved bool, err error) {
	known := func() (int64, bool) {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.state.view != v || a.state.known == nil {
			return 0, false
		}
		save, ok := a.state.known.newest(a.wall())
		return save.Revision, ok
	}
	revision, ok := known()
	if ok && at.revision < revision || len(a.unmade) > 0 {
		saves, _, err := a.saves(ctx, b, v.cluster)
		if err != nil {
			return 0, false, err
		}
		a.remember(v, saves)
		revision, ok = known()
	}
	return revision, !ok || at.revision != revision, nil
}

func (a *Agent) stays(v view, moment time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.view == v && a.state.known != nil {
		a.state.known.current = moment
	}
}

// begins puts off a save whose name the agent knows, made or failed, until a pass in another second.
// A Put of that name would take the place of the save that was made, and its failure would hide or delete it.
func (a *Agent) begins(v view, save objectstore.Save, r *request) bool {
	_, failed := a.unmade[save.Key()]
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.view != v || failed || slices.Contains(a.state.known.saves, save) {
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
	// Who asked wants a save of the cluster that the member has now, and gets it from the next pass.
	if r != nil && s.view.cluster == v.cluster {
		r.done, r.ended = made.Object, a.now()
	}
}

func (a *Agent) watch(ctx context.Context, giveUp context.CancelCauseFunc, awaits *atomic.Pointer[time.Time]) {
	each(ctx, watchEvery, func() {
		if since := awaits.Load(); since != nil && a.now().Sub(*since) >= stall {
			giveUp(errStalled)
		}
	})
}

// guard watches etcd while its snapshot is open.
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
