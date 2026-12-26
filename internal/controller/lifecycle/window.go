// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"fmt"
	"time"
	_ "time/tzdata"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// window opens every day.
// Its begin and end are minutes after midnight in zone, and end is on the next day unless it is after begin.
type window struct {
	begin, end int
	zone       *time.Location
}

func windowOf(cp *lodiav1alpha1.ControlPlane) (*window, error) {
	if cp.Spec.Maintenance == nil || cp.Spec.Maintenance.TimeWindow == (lodiav1alpha1.MaintenanceWindow{}) {
		return nil, nil
	}
	spec := cp.Spec.Maintenance.TimeWindow
	zone, err := time.UTC, error(nil)
	switch spec.TimeZone {
	case "":
	// time.LoadLocation would take it for the operator's own zone.
	case "Local":
		err = fmt.Errorf("spec.maintenance.timeWindow.timeZone %s is no time zone that Lodia knows: write it like Europe/Kyiv", spec.TimeZone)
	default:
		if zone, err = time.LoadLocation(spec.TimeZone); err != nil {
			err = fmt.Errorf("spec.maintenance.timeWindow.timeZone %s is no time zone that Lodia knows: write it like Europe/Kyiv", spec.TimeZone)
		}
	}
	if err != nil {
		return nil, err
	}
	return &window{begin: minutes(spec.Begin), end: minutes(spec.End), zone: zone}, nil
}

// minutes takes HH:MM unchecked, since the schema's pattern holds it.
func minutes(clock string) int {
	return (int(clock[0]-'0')*10+int(clock[1]-'0'))*60 + int(clock[3]-'0')*10 + int(clock[4]-'0')
}

func (w *window) state(now time.Time) (open bool, next time.Time) {
	local := now.In(w.zone)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	for day := -1; day <= 2; day++ {
		start, end := w.span(today.AddDate(0, 0, day))
		switch {
		// Daylight saving skips it on this day.
		case !start.Before(end):
		case !now.Before(start) && now.Before(end):
			open = true
		case start.After(now) && next.IsZero():
			next = start
		}
	}
	return open, next
}

// span is the window of a local date, given as a UTC midnight.
// It lasts from when the clock first shows begin until it first shows end.
// So it is empty inside an hour that daylight saving skips, and opens once inside one that it repeats.
func (w *window) span(date time.Time) (start, end time.Time) {
	start = w.first(date, w.begin)
	if w.end > w.begin {
		return start, w.first(date, w.end)
	}
	return start, w.first(date.AddDate(0, 0, 1), w.end)
}

// first is when the clock first shows minute or later on date.
// Where daylight saving repeats that time it is the earlier of the two, and where it skips it the end of the jump.
func (w *window) first(date time.Time, minute int) time.Time {
	wall := date.Add(time.Duration(minute) * time.Minute)
	var found time.Time
	for _, probe := range []time.Time{wall.Add(-24 * time.Hour), wall.Add(24 * time.Hour)} {
		_, offset := probe.In(w.zone).Zone()
		t := wall.Add(-time.Duration(offset) * time.Second)
		if wallClock(t.In(w.zone)).Equal(wall) && (found.IsZero() || t.Before(found)) {
			found = t
		}
	}
	if !found.IsZero() {
		return found
	}
	_, after := wall.Add(24 * time.Hour).In(w.zone).Zone()
	_, jump := wall.Add(-time.Duration(after) * time.Second).In(w.zone).ZoneBounds()
	return jump
}

// wallClock is what t shows in its zone, as if that were UTC.
func wallClock(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}
