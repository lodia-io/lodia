// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"cmp"
	"hash/fnv"
	"slices"
	"time"

	"github.com/robfig/cron/v3"

	"go.lodia.io/lodia/internal/objectstore"
)

type plan struct {
	schedule cron.Schedule
	// shift is how much later than the schedule's instants the saves are due.
	shift  time.Duration
	period time.Duration
}

// shift spreads the saves of the ControlPlanes of one class over an hour.
func shift(controlPlane string) time.Duration {
	h := fnv.New64a()
	_, _ = h.Write([]byte(controlPlane))
	return time.Duration(h.Sum64()%3600) * time.Second
}

// inOrder puts the newest save last: by the revision, which no clock decides, and then by the time.
// Of one revision those dated after now are the oldest.
// Else the saves of a clock that was put right would outlast each new one, and a cluster at rest would save without end.
func inOrder(saves []objectstore.Save, now time.Time) []objectstore.Save {
	slices.SortFunc(saves, func(a, b objectstore.Save) int {
		if of := cmp.Compare(a.Revision, b.Revision); of != 0 {
			return of
		}
		if ahead := a.Time.After(now); ahead != b.Time.After(now) {
			if ahead {
				return -1
			}
			return 1
		}
		return cmp.Or(a.Time.Compare(b.Time), cmp.Compare(a.Member, b.Member), cmp.Compare(a.Cause, b.Cause))
	})
	return saves
}

type directory struct {
	saves []objectstore.Save
	read  time.Time
	// current is until when the newest save is known to hold everything, and zero where a clock that was wrong said so.
	current time.Time
}

func (d *directory) newest(now time.Time) (objectstore.Save, bool) {
	if len(d.saves) == 0 {
		return objectstore.Save{}, false
	}
	return inOrder(d.saves, now)[len(d.saves)-1], true
}

// scheduled is the time of the newest scheduled save, or else of the oldest save.
func (d *directory) scheduled(now time.Time) time.Time {
	saves := inOrder(d.saves, now)
	for _, s := range slices.Backward(saves) {
		if s.Cause == objectstore.CauseScheduled {
			return s.Time
		}
	}
	return saves[0].Time
}

// next is the cause and the instant of the next save, and a zero instant says that none comes.
func (p plan) next(d *directory, took time.Duration, now time.Time) (objectstore.Cause, time.Time) {
	// A time after now is of a clock that was put right since.
	atOnce := d.read
	if atOnce.After(now) {
		atOnce = now
	}
	if len(d.saves) == 0 {
		return objectstore.CauseFirst, atOnce
	}
	scheduled := atOnce
	if last := d.scheduled(now); !last.After(now) {
		if scheduled = p.schedule.Next(last.Add(-p.shift)); !scheduled.IsZero() {
			scheduled = scheduled.Add(p.shift)
		}
	}
	if p.period == 0 {
		return objectstore.CauseScheduled, scheduled
	}
	byPeriod := atOnce
	if !d.current.IsZero() && !d.current.After(now) {
		byPeriod = d.current.Add(max(p.period, min(2*p.period, 10*took)))
	}
	if scheduled.IsZero() || scheduled.After(now) && byPeriod.Before(scheduled) {
		return objectstore.CausePeriod, byPeriod
	}
	return objectstore.CauseScheduled, scheduled
}
