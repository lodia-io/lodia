// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Latches hold what the sampler tells of each ControlPlane's etcd.
// That is whether it last found it full, and the newest restore of a member that no pass has found on record yet.
// They live in the operator's memory.
// The next leader's sampler tells a lost restore again only if it came from snapshots and the newest on record did not (SampleReconciler.tell).
type Latches struct {
	told chan event.GenericEvent
	mu   sync.Mutex
	held map[types.NamespacedName]*latch
	full map[types.NamespacedName]fullness
}

func NewLatches() *Latches {
	return &Latches{told: make(chan event.GenericEvent), held: map[types.NamespacedName]*latch{}, full: map[types.NamespacedName]fullness{}}
}

type fullness struct {
	uid  types.UID
	full bool
}

type latch struct {
	uid  types.UID
	told lodiav1alpha1.MemberRestoreStatus
	// sent is the record that was last sent for told.
	sent lodiav1alpha1.MemberRestoreStatus
}

// Record is the status.memberRestore that a pass over cp writes: what cp holds, or what the sampler has told since.
// A latch goes only once cp holds the record that was sent for it, so a write that conflicted or never landed is decided again.
func (s *Latches) Record(cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.MemberRestoreStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	recorded, key := cp.Status.MemberRestore, client.ObjectKeyFromObject(cp)
	l := s.held[key]
	if l == nil || l.uid != cp.UID {
		return recorded
	}
	record := l.told
	if recorded != (lodiav1alpha1.MemberRestoreStatus{}) {
		if same(l.sent, recorded) {
			delete(s.held, key)
			return recorded
		}
		// Always later than the one before, whatever the clocks of two replicas say, so that the annotation that restarts the components moves.
		if !record.DetectionTime.After(recorded.DetectionTime.Time) {
			record.DetectionTime = metav1.NewTime(recorded.DetectionTime.Add(time.Second))
		}
	}
	l.sent = record
	return record
}

func (s *Latches) tell(key types.NamespacedName, uid types.UID, told lodiav1alpha1.MemberRestoreStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held[key] = &latch{uid: uid, told: told}
}

func (s *Latches) newest(key types.NamespacedName, uid types.UID) (lodiav1alpha1.MemberRestoreFrom, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.held[key]
	if l == nil || l.uid != uid {
		return "", false
	}
	return l.told.From, true
}

// Full says that the etcd refuses writes at its quota. What cp has on record stands until the sampler has looked.
func (s *Latches) Full(cp *lodiav1alpha1.ControlPlane) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if told := s.full[client.ObjectKeyFromObject(cp)]; told.uid == cp.UID {
		return told.full
	}
	return recordedFull(cp)
}

func recordedFull(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	return c != nil && c.Reason == lodiav1alpha1.ReasonSpaceExceeded
}

func (s *Latches) tellFull(cp *lodiav1alpha1.ControlPlane, full bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.full[client.ObjectKeyFromObject(cp)] = fullness{uid: cp.UID, full: full}
}

func (s *Latches) forget(key types.NamespacedName) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.held, key)
	delete(s.full, key)
}

// send does not hold the lock, and ends with its pass where nobody takes it: the channel is read only while the controller that takes it runs
// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/source/source.go#L175-L266).
func (s *Latches) send(ctx context.Context, cp client.Object) {
	select {
	case s.told <- event.GenericEvent{Object: cp}:
	case <-ctx.Done():
	}
}

// same leaves completionTime out.
func same(a, b lodiav1alpha1.MemberRestoreStatus) bool {
	return a.Member == b.Member && a.DetectionTime.Equal(&b.DetectionTime) && a.From == b.From
}
