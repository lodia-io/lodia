// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Latches hold, for each ControlPlane, the newest restore of a member that the
// sampler told and the reconciler has not recorded yet. They live in the
// operator's memory. The next leader's sampler tells a lost one again only if
// it came from snapshots and the newest on record did not
// (SampleReconciler.tell).
type Latches struct {
	told chan event.GenericEvent
	mu   sync.Mutex
	held map[types.NamespacedName]*latch
}

func NewLatches() *Latches {
	return &Latches{told: make(chan event.GenericEvent), held: map[types.NamespacedName]*latch{}}
}

type latch struct {
	uid  types.UID
	told lodiav1alpha1.MemberRestoreStatus
	// based says that a pass has taken the latch. base is the record that it
	// read live, which can be none.
	based bool
	base  lodiav1alpha1.MemberRestoreStatus
}

// is says whether the sampler has told nothing else since other was taken. It
// never compares which time is later, since each is from the clock of the
// replica that told it.
func (l *latch) is(other latch) bool {
	return l.uid == other.uid && same(l.told, other.told)
}

// record is always later than base, whatever the clocks of the replicas say, so
// that the annotation that restarts the control plane moves.
func (l latch) record(base lodiav1alpha1.MemberRestoreStatus) lodiav1alpha1.MemberRestoreStatus {
	record := l.told
	if base != (lodiav1alpha1.MemberRestoreStatus{}) && !record.DetectionTime.After(base.DetectionTime.Time) {
		record.DetectionTime = metav1.NewTime(base.DetectionTime.Add(time.Second))
	}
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

func (s *Latches) untaken(key types.NamespacedName, uid types.UID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.held[key]
	return l != nil && l.uid == uid && !l.based
}

func (s *Latches) take(key types.NamespacedName) (latch, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.held[key]
	if l == nil {
		return latch{}, false
	}
	return *l, true
}

func (s *Latches) setBase(key types.NamespacedName, taken latch, base lodiav1alpha1.MemberRestoreStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l := s.held[key]; l != nil && l.is(taken) {
		l.based, l.base = true, base
	}
}

func (s *Latches) drop(key types.NamespacedName, taken latch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l := s.held[key]; l != nil && l.is(taken) {
		delete(s.held, key)
	}
}

func (s *Latches) forget(key types.NamespacedName) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.held, key)
}

// send does not hold the lock, and ends with its pass where nobody takes it:
// the channel is read only while the reconciler's controller runs
// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.3/pkg/source/source.go#L175-L266).
func (s *Latches) send(ctx context.Context, cp client.Object) {
	select {
	case s.told <- event.GenericEvent{Object: cp}:
	case <-ctx.Done():
	}
}

// same leaves reportTime out.
func same(a, b lodiav1alpha1.MemberRestoreStatus) bool {
	return a.Member == b.Member && a.DetectionTime.Equal(&b.DetectionTime) && a.From == b.From
}
