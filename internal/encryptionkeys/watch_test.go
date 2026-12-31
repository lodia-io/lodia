// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package encryptionkeys_test

import (
	"slices"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/encryptionkeys"
)

func TestTheValuesAreLookedAtAtOnceAfterTheFiveMinutesAndOnceADay(t *testing.T) {
	const day = 24 * time.Hour
	type look struct {
		after   time.Duration
		settled bool
	}
	for _, row := range []struct {
		name    string
		loaded  bool
		missing bool
		shown   func(after time.Duration) bool
		asks    func(after time.Duration) bool
		whole   time.Duration
		want    []look
	}{
		{name: "a new file that every server shows after a minute", shown: func(after time.Duration) bool { return after >= time.Minute }, whole: 2*day + time.Hour,
			want: []look{{0, false}, {6 * time.Minute, true}, {day + 6*time.Minute, true}, {2*day + 6*time.Minute, true}}},
		{name: "a file that status names as loaded already", loaded: true, whole: day + time.Hour,
			want: []look{{0, false}, {5 * time.Minute, true}, {day + 5*time.Minute, true}}},
		{name: "a file that lacks a key", missing: true, shown: func(time.Duration) bool { return true }, whole: 12 * time.Minute,
			want: []look{{0, false}, {5 * time.Minute, true}, {10 * time.Minute, true}}},
		{name: "a server that shows another file in the fourth minute", shown: func(after time.Duration) bool { return after != 4*time.Minute }, whole: 10 * time.Minute,
			want: []look{{0, false}, {9*time.Minute + 10*time.Second, true}}},
		{name: "servers that nobody asks for a minute and ten seconds", shown: func(time.Duration) bool { return true }, asks: func(after time.Duration) bool { return after < 3*time.Minute || after > 4*time.Minute }, whole: 10 * time.Minute,
			want: []look{{0, false}, {9*time.Minute + 10*time.Second, true}}},
		{name: "a server that never shows it", shown: func(time.Duration) bool { return false }, whole: day + time.Hour,
			want: []look{{0, false}, {day, false}}},
	} {
		began := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		var watch encryptionkeys.Watch
		var got []look
		loaded := row.loaded
		for after := time.Duration(0); after <= row.whole; after += 10 * time.Second {
			now := began.Add(after)
			if row.asks != nil && !row.asks(after) {
				continue
			}
			if !loaded {
				watch.Shown(row.shown(after), now)
			}
			if !watch.Due(row.missing).After(now) {
				settled := watch.Look(loaded, now)
				got = append(got, look{after, settled})
				loaded = loaded || settled && !row.missing
			}
		}
		if !slices.Equal(got, row.want) {
			t.Errorf("over %s the looks are %v, want %v", row.name, got, row.want)
		}
	}
}
