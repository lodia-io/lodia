// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage

import (
	"crypto/sha1" //nolint:gosec // G505: etcd makes its IDs with it
	"encoding/binary"
)

// Cluster is the ID of the cluster that the word starts, before it exists.
// etcd reckons a first member's ID from its peer URL and the token
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/membership/member.go#L63-L76),
// and a cluster's from its first members' IDs
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/membership/cluster.go#L231-L239).
func (w Word) Cluster(controlPlaneUID, peerURL string) ID {
	member := sha1.Sum([]byte(peerURL + w.Token(controlPlaneUID))) //nolint:gosec // G401: etcd's own
	cluster := sha1.Sum(member[:8])                                //nolint:gosec // G401: etcd's own
	return ID(binary.BigEndian.Uint64(cluster[:8]))
}
