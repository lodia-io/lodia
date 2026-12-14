// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"testing"
)

func TestATimeIsParsedWithTheLayoutOfItsKind(t *testing.T) {
	for _, c := range []struct {
		name  string
		read  func() error
		valid bool
	}{
		{"a condition's time without a fraction", func() error {
			_, err := nodeConditionOf([]byte(`{"type":"Ready","lastTransitionTime":"2026-11-13T10:00:00Z"}`))
			return err
		}, true},
		{"a condition's time with a fraction and an offset", func() error {
			_, err := nodeConditionOf([]byte(`{"type":"Ready","lastTransitionTime":"2026-11-13T10:00:00.5+02:00"}`))
			return err
		}, true},
		{"a Lease's time with microseconds", func() error {
			_, err := leaderLeaseFrom([]byte(`{"spec":{"renewTime":"2026-11-13T10:00:00.000001Z"}}`))
			return err
		}, true},
		{"a Lease's time without microseconds", func() error {
			_, err := leaderLeaseFrom([]byte(`{"spec":{"renewTime":"2026-11-13T10:00:00Z"}}`))
			return err
		}, false},
		{"a condition's time of letters", func() error {
			_, err := nodeConditionOf([]byte(`{"type":"Ready","lastTransitionTime":"yesterday"}`))
			return err
		}, false},
		{"a condition's time that is null", func() error {
			_, err := nodeConditionOf([]byte(`{"type":"Ready","lastTransitionTime":null}`))
			return err
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := c.read(); (err == nil) != c.valid {
				t.Errorf("the read returned %v, want a valid time: %t", err, c.valid)
			}
		})
	}
}
