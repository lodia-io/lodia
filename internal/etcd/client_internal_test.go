// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"slices"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestAnAlarmIsReadWithOneSpaceAndWithTwoAndNothingElseIsOne(t *testing.T) {
	said := &clientv3.StatusResponse{Errors: []string{
		"memberID:161 alarm:NOSPACE", "memberID:18446744073709551615  alarm:CORRUPT",
		"etcdserver: no leader", "etcdserver: storage error: memberID:1 alarm:NOSPACE", "memberID:x alarm:NOSPACE", "memberID:162 alarm:LATER",
	}}
	want := []Alarm{{Member: 0xffffffffffffffff, Type: etcdserverpb.AlarmType_CORRUPT.String()}, {Member: 0xa1, Type: etcdserverpb.AlarmType_NOSPACE.String()}}
	if got := alarms(said); !slices.Equal(got, want) {
		t.Errorf("the alarms are %v, want %v", got, want)
	}
}
