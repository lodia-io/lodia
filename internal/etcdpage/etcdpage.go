// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcdpage holds the forms in which the operator and the programs of an etcd pod tell each other something.
// It imports the standard library alone, since those programs link none of the operator's packages.
package etcdpage

import (
	"fmt"
	"strconv"
)

// Of these ports etcd opens PortHTTP and PortMetrics on the pod's loopback alone.
const (
	PortClients = 2379
	PortPeers   = 2380
	PortHelper  = 2381
	PortHTTP    = 2383
	PortMetrics = 2386
)

// ID is etcd's own, of a cluster or of a member, and not the id of a word.
type ID uint64

func ParseID(s string) (ID, error) {
	n, err := strconv.ParseUint(s, 16, 64)
	id := ID(n)
	if err != nil || id.String() != s {
		return 0, fmt.Errorf("%q is not an ID of 16 lower-case hex digits", s)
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
