// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func restoredMember(member string, after time.Duration, from lodiav1alpha1.MemberRestoreFrom) lodiav1alpha1.MemberRestoreStatus {
	return lodiav1alpha1.MemberRestoreStatus{Member: member, DetectionTime: metav1.NewTime(toldAt.Truncate(time.Second).Add(after)), From: from}
}

func TestALatchIsRecordedPastTheRecordItReplaces(t *testing.T) {
	const snapshots, empty = lodiav1alpha1.MemberRestoreFromSnapshots, lodiav1alpha1.MemberRestoreFromEmpty
	for _, c := range []struct {
		name                   string
		recorded, latch, wants lodiav1alpha1.MemberRestoreStatus
	}{
		{"no record", lodiav1alpha1.MemberRestoreStatus{}, restoredMember("dev-etcd-0", 0, snapshots), restoredMember("dev-etcd-0", 0, snapshots)},
		{"a record stamped later by another replica's clock", restoredMember("dev-etcd-0", time.Hour, snapshots), restoredMember("dev-etcd-1", 0, empty), restoredMember("dev-etcd-1", time.Hour+time.Second, empty)},
		{"a latch equal to the record", restoredMember("dev-etcd-0", 0, snapshots), restoredMember("dev-etcd-0", 0, snapshots), restoredMember("dev-etcd-0", time.Second, snapshots)},
		{"a latch that differs only in from", restoredMember("dev-etcd-0", 0, snapshots), restoredMember("dev-etcd-0", 0, empty), restoredMember("dev-etcd-0", time.Second, empty)},
		{"a latch after the record", restoredMember("dev-etcd-0", 0, snapshots), restoredMember("dev-etcd-0", time.Minute, snapshots), restoredMember("dev-etcd-0", time.Minute, snapshots)},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, latches := ruleControlPlane(), NewLatches()
			cp.Status.MemberRestore = c.recorded
			latches.tell(client.ObjectKeyFromObject(cp), cp.UID, c.latch)
			if got := latches.Record(cp); !same(got, c.wants) {
				t.Errorf("the record is %+v, want %+v", got, c.wants)
			}
		})
	}
}

func TestALatchGoesOnceAPassFindsItsRecordOnItsCopyAndNotBefore(t *testing.T) {
	first := restoredMember("dev-etcd-0", 0, lodiav1alpha1.MemberRestoreFromSnapshots)
	second := restoredMember("dev-etcd-0", -time.Minute, lodiav1alpha1.MemberRestoreFromEmpty)
	others := restoredMember("dev-etcd-0", time.Hour, lodiav1alpha1.MemberRestoreFromEmpty)
	for _, c := range []struct {
		name string
		// lands is what the next pass finds on record, after one that sent the first.
		lands  lodiav1alpha1.MemberRestoreStatus
		told   *lodiav1alpha1.MemberRestoreStatus
		wants  lodiav1alpha1.MemberRestoreStatus
		stands bool
	}{
		{"a write that conflicted, or never landed", lodiav1alpha1.MemberRestoreStatus{}, nil, first, true},
		{"a write that landed", first, nil, first, false},
		{"another restore told before the first landed", first, &second, restoredMember("dev-etcd-0", time.Second, lodiav1alpha1.MemberRestoreFromEmpty), true},
		{"a record of the leader before that landed first", others, nil, restoredMember("dev-etcd-0", time.Hour+time.Second, lodiav1alpha1.MemberRestoreFromSnapshots), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, latches := ruleControlPlane(), NewLatches()
			key := client.ObjectKeyFromObject(cp)
			latches.tell(key, cp.UID, first)
			if got := latches.Record(cp); !same(got, first) {
				t.Fatalf("the first pass records %+v, want %+v", got, first)
			}
			if c.told != nil {
				latches.tell(key, cp.UID, *c.told)
			}
			cp.Status.MemberRestore = c.lands
			for range 2 {
				if got := latches.Record(cp); !same(got, c.wants) {
					t.Errorf("the next pass records %+v, want %+v", got, c.wants)
				}
			}
			if _, stands := latches.newest(key, cp.UID); stands != c.stands {
				t.Errorf("the latch stands: %t, want %t", stands, c.stands)
			}
		})
	}
}

func TestALatchOfAPredecessorIsNeitherRecordedNorLetGo(t *testing.T) {
	cp, latches := ruleControlPlane(), NewLatches()
	key := client.ObjectKeyFromObject(cp)
	latches.tell(key, "uid-of-a-predecessor", restoredMember("dev-etcd-0", 0, lodiav1alpha1.MemberRestoreFromSnapshots))
	if got := latches.Record(cp); got != (lodiav1alpha1.MemberRestoreStatus{}) {
		t.Errorf("the record is %+v, want none", got)
	}
	if _, stands := latches.newest(key, "uid-of-a-predecessor"); !stands {
		t.Error("the predecessor's latch went, want it left to the sampler")
	}
}
