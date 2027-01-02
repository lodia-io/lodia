// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcdpage holds the forms in which the operator and the programs of an etcd pod tell each other something.
// It imports the standard library alone: a change in a package that those programs link gives their image another digest, and that rolls every etcd.
package etcdpage

import (
	"fmt"
	"strconv"
	"strings"
)

// Of these ports only PortClients, PortPeers and PortHelper are open beyond the pod's loopback.
const (
	PortClients = 2379
	PortPeers   = 2380
	PortHelper  = 2381
	PortAgent   = 2382
	PortHTTP    = 2383
	// PortTrialClients and PortTrialPeers are of the etcd that a trial runs while the member's does not.
	PortTrialClients = 2384
	PortTrialPeers   = 2385
	PortMetrics      = 2386
)

// The agent puts the save that a word names into FetchDir, beside etcd's directory, in a file of the word's ID and one of these endings.
const (
	FetchDir = "fetch"
	// PartSuffix is of a download that has not ended.
	PartSuffix = ".db.part"
	SaveSuffix = ".db"
	// FailedSuffix is of a file whose one line says why the agent has given the download up.
	FailedSuffix = ".failed"
)

// ID is etcd's own, of a cluster or of a member, and not the id of a word.
type ID uint64

func ParseID(s string) (ID, error) {
	n, err := strconv.ParseUint(s, 16, 64)
	id := ID(n)
	if err != nil || id.String() != s {
		return 0, fmt.Errorf("%s is not an ID of 16 lower-case hex digits", quote(s))
	}
	return id, nil
}

// String keeps the leading zeros, which etcd's own form leaves out
// (https://github.com/etcd-io/etcd/blob/v3.7.5/client/pkg/types/id.go#L27-L29).
func (id ID) String() string {
	return fmt.Sprintf("%016x", uint64(id))
}

func (id ID) MarshalText() ([]byte, error) {
	return []byte(id.String()), nil
}

func (id *ID) UnmarshalText(text []byte) error {
	parsed, err := ParseID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// quote cuts a long value, since an error goes into the helper's page and its short termination message.
func quote(s string) string {
	const most = 64
	if len(s) <= most {
		return strconv.Quote(s)
	}
	return strconv.Quote(strings.ToValidUTF8(s[:most], "")) + "…"
}
