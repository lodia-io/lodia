// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"fmt"
	"regexp"
	"strconv"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
)

// Cause is why a save was made.
type Cause string

const (
	CauseFirst     Cause = "first"
	CauseScheduled Cause = "scheduled"
	CausePeriod    Cause = "period"
	CauseAsked     Cause = "asked"
)

// Save is a whole copy of an etcd in the store, by what its name says.
type Save struct {
	Cluster  etcdpage.ID
	Revision int64
	// Time has whole seconds in a name.
	Time time.Time
	// Member is the one that saved.
	Member etcdpage.ID
	Cause  Cause
}

const saveTime = "20060102T150405Z"

var saveName = regexp.MustCompile(`^snapshots/([^/]+)/([0-9]{19})-([0-9]{8}T[0-9]{6}Z)-([^-]+)-(first|scheduled|period|asked)\.db\.zst$`)

// Key is the save's name in the store, relative to the prefix of a Handle.
func (s Save) Key() string {
	return fmt.Sprintf("snapshots/%s/%019d-%s-%s-%s.db.zst", s.Cluster, s.Revision, s.Time.UTC().Format(saveTime), s.Member, s.Cause)
}

func ParseSave(key string) (Save, error) {
	no := func() (Save, error) {
		return Save{}, fmt.Errorf("%q is not the name of a save, which is snapshots/<cluster>/<revision>-<time>-<member>-<cause>.db.zst", key)
	}
	parts := saveName.FindStringSubmatch(key)
	if parts == nil {
		return no()
	}
	cluster, err := etcdpage.ParseID(parts[1])
	if err != nil {
		return no()
	}
	revision, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return no()
	}
	at, err := time.Parse(saveTime, parts[3])
	if err != nil {
		return no()
	}
	member, err := etcdpage.ParseID(parts[4])
	if err != nil {
		return no()
	}
	return Save{Cluster: cluster, Revision: revision, Time: at, Member: member, Cause: Cause(parts[5])}, nil
}
