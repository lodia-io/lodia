// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestTallyTakesTheLargestSizesAndTheLeaderAQuorumNames(t *testing.T) {
	voting := []*etcdserverpb.Member{{ID: 1}, {ID: 2}, {ID: 3}}
	answer := func(leader uint64, size, used int64) *clientv3.StatusResponse {
		return &clientv3.StatusResponse{Leader: leader, DbSize: size, DbSizeInUse: used}
	}
	for _, c := range []struct {
		name       string
		answers    []*clientv3.StatusResponse
		wantLeader bool
		wantSize   int64
		wantUsed   int64
	}{
		{"the largest size answered in the middle, and the most in use by another", []*clientv3.StatusResponse{answer(1, 10, 9), answer(1, 30, 5), answer(1, 20, 7)}, true, 30, 9},
		{"a quorum naming no leader", []*clientv3.StatusResponse{answer(0, 10, 10), answer(0, 10, 10), answer(1, 10, 10)}, false, 10, 10},
		{"a quorum naming one leader and a member another", []*clientv3.StatusResponse{answer(1, 10, 10), answer(2, 10, 10), answer(1, 10, 10)}, true, 10, 10},
	} {
		t.Run(c.name, func(t *testing.T) {
			for range 64 {
				got := tally(voting, c.answers)
				if got.HasLeader != c.wantLeader || got.DBSize == nil || *got.DBSize != c.wantSize || got.DBSizeInUse != c.wantUsed {
					t.Fatalf("tally gives %+v with size %v, want leader %t, size %d and %d in use", got, got.DBSize, c.wantLeader, c.wantSize, c.wantUsed)
				}
			}
		})
	}
}
