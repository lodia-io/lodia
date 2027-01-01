// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"testing"
	"time"

	"go.lodia.io/lodia/internal/objectstore"
)

func saved(cause objectstore.Cause) objectstore.Save {
	return objectstore.Save{
		Cluster: 0x0123456789abcdef, Revision: 48213, Time: time.Date(2026, 12, 26, 15, 4, 5, 0, time.UTC),
		Member: 0x00000000deadbeef, Cause: cause,
	}
}

func TestASaveIsReadAsItIsWritten(t *testing.T) {
	for cause, name := range map[objectstore.Cause]string{
		objectstore.CauseFirst:     "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		objectstore.CauseScheduled: "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-scheduled.db.zst",
		objectstore.CausePeriod:    "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-period.db.zst",
		objectstore.CauseAsked:     "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-asked.db.zst",
	} {
		elsewhere := saved(cause)
		elsewhere.Time = elsewhere.Time.In(time.FixedZone("", 3*60*60))
		if got := elsewhere.Key(); got != name {
			t.Errorf("the save is named %q, want %q", got, name)
		}
		if got, err := objectstore.ParseSave(name); err != nil || got != saved(cause) {
			t.Errorf("%q is read as %+v, %v; want %+v", name, got, err, saved(cause))
		}
	}
}

func TestANameThatIsNoSaveIsNotRead(t *testing.T) {
	for what, name := range map[string]string{
		"another directory":              "backups/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"something before the directory": "x/snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"no cluster":                     "snapshots/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"a cluster in capitals":          "snapshots/0123456789ABCDEF/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"a cluster without its zeros":    "snapshots/123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"a revision without its zeros":   "snapshots/0123456789abcdef/48213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"a revision past etcd's":         "snapshots/0123456789abcdef/9999999999999999999-20261226T150405Z-00000000deadbeef-first.db.zst",
		"a revision below zero":          "snapshots/0123456789abcdef/-000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst",
		"a time with colons":             "snapshots/0123456789abcdef/0000000000000048213-2026-12-26T15:04:05Z-00000000deadbeef-first.db.zst",
		"a day that no month has":        "snapshots/0123456789abcdef/0000000000000048213-20260230T150405Z-00000000deadbeef-first.db.zst",
		"a time with a fraction":         "snapshots/0123456789abcdef/0000000000000048213-20261226T150405.5Z-00000000deadbeef-first.db.zst",
		"a time of another zone":         "snapshots/0123456789abcdef/0000000000000048213-20261226T150405+0300-00000000deadbeef-first.db.zst",
		"no member":                      "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-first.db.zst",
		"a member without its zeros":     "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-deadbeef-first.db.zst",
		"no cause":                       "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef.db.zst",
		"another cause":                  "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-manual.db.zst",
		"another ending":                 "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db",
		"something after the ending":     "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst.tmp",
		"a line's end":                   "snapshots/0123456789abcdef/0000000000000048213-20261226T150405Z-00000000deadbeef-first.db.zst\n",
	} {
		if got, err := objectstore.ParseSave(name); err == nil {
			t.Errorf("%s: %q is read as %+v, want no save", what, name, got)
		}
	}
}
