// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"testing"
	"time"

	"github.com/robfig/cron/v3"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
)

func TestWhatIsDueAndWhen(t *testing.T) {
	now := time.Date(2026, 12, 26, 14, 30, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	save := func(revision int64, at time.Time, cause objectstore.Cause) objectstore.Save {
		return objectstore.Save{Cluster: 1, Revision: revision, Time: at, Member: 2, Cause: cause}
	}
	const scheduled, first, period = objectstore.CauseScheduled, objectstore.CauseFirst, objectstore.CausePeriod
	read := ago(time.Minute)
	for _, c := range []struct {
		name    string
		cron    string
		shift   time.Duration
		period  time.Duration
		took    time.Duration
		saves   []objectstore.Save
		current time.Time
		cause   objectstore.Cause
		at      time.Time
	}{
		{name: "no save yet", cron: "0 0 * * *", cause: first, at: read},
		{
			name: "an instant since the newest scheduled save", cron: "0 * * * *", saves: []objectstore.Save{save(5, ago(2*time.Hour), scheduled)},
			cause: scheduled, at: ago(90 * time.Minute),
		},
		{
			name: "no instant since", cron: "0 * * * *", saves: []objectstore.Save{save(5, ago(10*time.Minute), scheduled)},
			cause: scheduled, at: now.Add(30 * time.Minute),
		},
		{
			name: "the shift moves the instant", cron: "0 * * * *", shift: 25 * time.Minute, saves: []objectstore.Save{save(5, ago(10*time.Minute), scheduled)},
			cause: scheduled, at: ago(5 * time.Minute),
		},
		{
			name: "no scheduled save yet, so the oldest save counts", cron: "0 * * * *",
			saves: []objectstore.Save{save(5, ago(2*time.Hour), first), save(6, ago(time.Minute), period)},
			cause: scheduled, at: ago(90 * time.Minute),
		},
		{
			name: "the newest scheduled save is dated in the future", cron: "0 0 * * *", saves: []objectstore.Save{save(5, now.Add(48*time.Hour), scheduled)},
			cause: scheduled, at: read,
		},
		{
			name: "of two at one revision the one in the future does not count", cron: "0 * * * *",
			saves: []objectstore.Save{save(5, ago(10*time.Minute), scheduled), save(5, now.Add(48*time.Hour), scheduled)},
			cause: scheduled, at: now.Add(30 * time.Minute),
		},
		{
			name: "an older revision with a later date does not count", cron: "0 * * * *",
			saves: []objectstore.Save{save(4, ago(time.Minute), scheduled), save(5, ago(2*time.Hour), scheduled)},
			cause: scheduled, at: ago(90 * time.Minute),
		},
		{name: "a schedule without an instant", cron: "0 0 30 2 *", saves: []objectstore.Save{save(5, ago(time.Hour), first)}, cause: scheduled},
		{
			name: "the period after the moment that is known", cron: "0 0 30 2 *", period: 5 * time.Minute,
			saves: []objectstore.Save{save(5, ago(time.Hour), first)}, current: ago(2 * time.Minute), cause: period, at: now.Add(3 * time.Minute),
		},
		{
			name: "ten times the last save's duration", cron: "0 0 30 2 *", period: 5 * time.Minute, took: 48 * time.Second,
			saves: []objectstore.Save{save(5, ago(time.Hour), first)}, current: ago(2 * time.Minute), cause: period, at: now.Add(6 * time.Minute),
		},
		{
			name: "two periods at most", cron: "0 0 30 2 *", period: 5 * time.Minute, took: time.Hour,
			saves: []objectstore.Save{save(5, ago(time.Hour), first)}, current: ago(2 * time.Minute), cause: period, at: now.Add(8 * time.Minute),
		},
		{
			name: "the moment that is known lies in the future", cron: "0 0 30 2 *", period: 5 * time.Minute,
			saves: []objectstore.Save{save(5, ago(time.Hour), first)}, current: now.Add(time.Hour), cause: period, at: read,
		},
		{
			name: "the newest save was dated in the future", cron: "0 0 30 2 *", period: 5 * time.Minute,
			saves: []objectstore.Save{save(5, ago(time.Hour), first), save(6, now.Add(time.Hour), period)}, cause: period, at: read,
		},
		{
			name: "both are late", cron: "0 * * * *", period: 5 * time.Minute, saves: []objectstore.Save{save(5, ago(2*time.Hour), scheduled)}, current: ago(2 * time.Hour),
			cause: scheduled, at: ago(90 * time.Minute),
		},
		{
			name: "the earlier of two to come", cron: "0 * * * *", period: 5 * time.Minute, saves: []objectstore.Save{save(5, ago(10*time.Minute), scheduled)}, current: ago(time.Minute),
			cause: period, at: now.Add(4 * time.Minute),
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			schedule, err := cron.ParseStandard(c.cron)
			if err != nil {
				t.Fatal(err)
			}
			p := plan{schedule: schedule, shift: c.shift, period: c.period}
			cause, at := p.next(&directory{saves: c.saves, read: read, current: c.current}, c.took, now)
			if cause != c.cause || !at.Equal(c.at) {
				t.Errorf("due is %q at %s, want %q at %s", cause, at, c.cause, c.at)
			}
		})
	}
}

func TestTheReadingOfAClockThatWasPutRightIsDueAtOnce(t *testing.T) {
	now := time.Date(2026, 12, 26, 14, 30, 0, 0, time.UTC)
	if cause, at := (plan{}).next(&directory{read: now.Add(2 * time.Hour)}, 0, now); cause != objectstore.CauseFirst || at.After(now) {
		t.Errorf("after the clock was put right the first save is due at %s, want %s", at, now)
	}
}

func TestTheShiftIsTheControlPlanesOwnAndWithinAnHour(t *testing.T) {
	for uid, want := range map[string]time.Duration{namespaceUID: 39*time.Minute + 32*time.Second, controlPlaneUID: 50*time.Minute + 5*time.Second} {
		if got := shift(uid); got != want {
			t.Errorf("the saves of %s are shifted by %s, want %s", uid, got, want)
		}
	}
}

func TestTheThreeNewestSavesAndTheNewestScheduledOnesStay(t *testing.T) {
	scheduled, other := objectstore.CauseScheduled, objectstore.CausePeriod
	for _, c := range []struct {
		name   string
		causes []objectstore.Cause
		keep   int
		want   string
	}{
		{"fewer than three", []objectstore.Cause{other, other}, 0, "++"},
		{"no scheduled one is kept", []objectstore.Cause{scheduled, scheduled, scheduled, scheduled}, 0, "-+++"},
		{"older scheduled ones", []objectstore.Cause{scheduled, other, scheduled, scheduled, other, other, other}, 2, "--++" + "+++"},
		{"a scheduled one among the three counts", []objectstore.Cause{scheduled, scheduled, other, scheduled, other, other}, 2, "-+-+++"},
	} {
		t.Run(c.name, func(t *testing.T) {
			saves := make([]objectstore.Save, len(c.causes))
			for i, cause := range c.causes {
				saves[i] = objectstore.Save{Cluster: etcdpage.ID(1), Revision: int64(i), Cause: cause}
			}
			got := ""
			for _, stays := range keeps(saves, c.keep) {
				if stays {
					got += "+"
				} else {
					got += "-"
				}
			}
			if got != c.want {
				t.Errorf("of the saves %v, the oldest first, %s stay, want %s", c.causes, got, c.want)
			}
		})
	}
}
