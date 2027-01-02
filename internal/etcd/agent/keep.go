// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"maps"
	"path"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
)

const (
	// newestKept are of any cause.
	newestKept = 3
	tidyEvery  = time.Hour
	// abandoned is twice the longest that a save is open, whoever makes it.
	abandoned = 2 * limit
	// gone is how long no listing may name an upload that broke off until it is taken for ended.
	// A part that was on its way can bring one back behind a listing without it
	// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html).
	gone = time.Minute
)

// nowhere is a size that no object has.
const nowhere = -1

// saves lists what the agent knows of a cluster's directory: a save whose Put failed is none to it, whatever the store holds under its name.
// It forgets such a name once the store lists none, or the whole of a save whose last answer alone was lost.
func (a *Agent) saves(ctx context.Context, b *bucket, cluster etcdpage.ID) ([]objectstore.Save, map[string]int64, error) {
	saves, sizes, err := b.saves(ctx, cluster)
	if err != nil {
		return nil, nil, err
	}
	maps.DeleteFunc(a.unmade, func(key string, whole int64) bool {
		held, listed := sizes[key]
		return !listed || held == whole
	})
	return slices.DeleteFunc(saves, func(s objectstore.Save) bool {
		_, failed := a.unmade[s.Key()]
		return failed
	}), sizes, nil
}

func (a *Agent) list(ctx context.Context, v view) error {
	b, err := a.cfg.Store.open()
	if err != nil {
		return err
	}
	saves, _, err := a.saves(ctx, b, v.cluster)
	if err != nil {
		return err
	}
	a.remember(v, saves)
	return nil
}

// remember takes over what the store has just listed, unless the member leads otherwise by now.
func (a *Agent) remember(v view, saves []objectstore.Save) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.view != v {
		return
	}
	now := a.wall()
	next := &directory{saves: saves, read: now}
	if newest, ok := next.newest(now); ok && !newest.Time.After(now) {
		next.current = newest.Time
	}
	if before := a.state.known; before != nil {
		next.read = before.read
		was, _ := before.newest(now)
		if is, _ := next.newest(now); is == was {
			next.current = before.current
		}
	}
	a.state.known = next
}

func (a *Agent) tidy(ctx context.Context, v view) {
	if !a.stands(v) {
		return
	}
	if a.tidiedEra != v.era || a.tidied.IsZero() || a.now().Sub(a.tidied) >= tidyEvery {
		if a.round(ctx, &a.state.failed.retention, "retention", func(ctx context.Context) error { return a.retain(ctx, v) }) {
			a.tidied, a.tidiedEra = a.now(), v.era
		}
	}
	if a.late && a.round(ctx, &a.state.failed.uploads, "uploads", func(ctx context.Context) error { return a.endAbandoned(ctx, v.cluster) }) {
		a.late = false
	}
}

// retain goes by one listing of its own, so that it never deletes what it has not just seen with everything beside it.
func (a *Agent) retain(ctx context.Context, v view) error {
	b, err := a.cfg.Store.open()
	if err != nil {
		return err
	}
	saves, _, err := a.saves(ctx, b, v.cluster)
	if err != nil {
		return err
	}
	a.late = true
	var refused error
	left := make([]objectstore.Save, 0, len(saves))
	for i, kept := range keeps(inOrder(saves, a.wall()), a.cfg.Keep) {
		// A store that gives no answer now gives the next deletion none either.
		if kept || refused != nil && !answered(refused) {
			left = append(left, saves[i])
			continue
		}
		if err := b.DeleteSave(ctx, saves[i]); err != nil {
			left = append(left, saves[i])
			if refused == nil || !answered(err) {
				refused = &worded{words: "the save " + saves[i].Key() + " was not deleted: " + storeSays(err).Error(), cause: err}
			}
			continue
		}
		a.log.InfoContext(ctx, "deleted", "object", saves[i].Key())
	}
	a.remember(v, left)
	return refused
}

// keeps says of each save, the newest last, whether it stays.
func keeps(saves []objectstore.Save, scheduled int) []bool {
	stays := make([]bool, len(saves))
	for i, save := range slices.Backward(saves) {
		stays[i] = i >= len(saves)-newestKept
		if save.Cause == objectstore.CauseScheduled && scheduled > 0 {
			stays[i] = true
			scheduled--
		}
	}
	return stays
}

func answered(err error) bool {
	_, refused := errors.AsType[*objectstore.Refused](err)
	_, failed := errors.AsType[interface {
		error
		ErrorCode() string
	}](err)
	return refused || failed
}

// leftover is an upload that this agent broke off.
type leftover struct {
	key string
	// seen is when it broke off, or when a listing named it last.
	seen time.Time
	// stands is false once it was ended, or the last listing did not name it.
	stands bool
}

func (l leftover) names(u objectstore.Upload) bool {
	return u.Key == l.key
}

func (a *Agent) sweep(ctx context.Context) error {
	b, err := a.cfg.Store.open()
	if err != nil {
		return err
	}
	var uploads []objectstore.Upload
	var listed []string
	for _, l := range a.left {
		directory := path.Dir(l.key)
		if slices.Contains(listed, directory) {
			continue
		}
		unfinished, err := b.Unfinished(ctx, directory)
		if err != nil {
			return storeSays(err)
		}
		uploads, listed = append(uploads, unfinished...), append(listed, directory)
	}
	for i := range a.left {
		l := &a.left[i]
		if l.stands = slices.ContainsFunc(uploads, l.names); l.stands {
			l.seen = a.now()
		}
	}
	uploads = slices.DeleteFunc(uploads, func(u objectstore.Upload) bool {
		return !slices.ContainsFunc(a.left, func(l leftover) bool { return l.names(u) })
	})
	a.left = slices.DeleteFunc(a.left, func(l leftover) bool { return !l.stands && a.now().Sub(l.seen) >= gone })
	for _, upload := range uploads {
		if err := a.endUpload(ctx, b, upload); err != nil {
			return err
		}
		for i := range a.left {
			if l := &a.left[i]; l.names(upload) {
				l.stands = false
			}
		}
	}
	return nil
}

func (a *Agent) endAbandoned(ctx context.Context, cluster etcdpage.ID) error {
	b, err := a.cfg.Store.open()
	if err != nil {
		return err
	}
	uploads, err := b.Unfinished(ctx, saveDirectory(cluster))
	if err != nil {
		return storeSays(err)
	}
	now := a.wall()
	for _, upload := range uploads {
		if now.Sub(upload.Started) <= abandoned {
			continue
		}
		if err := a.endUpload(ctx, b, upload); err != nil {
			return err
		}
	}
	return nil
}

func (a *Agent) endUpload(ctx context.Context, b *bucket, upload objectstore.Upload) error {
	if err := b.End(ctx, upload); err != nil {
		return says("an upload that broke off was not ended: " + storeSays(err).Error())
	}
	a.log.InfoContext(ctx, "ended an upload that broke off", "object", upload.Key)
	return nil
}
