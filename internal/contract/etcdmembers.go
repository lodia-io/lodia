// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package contract

import (
	"time"

	"k8s.io/apimachinery/pkg/api/meta"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// EtcdMembers is what the builder's part for etcd says of a tenant's members to the one that writes their certificates
// (docs/decisions/etcds-certificates-are-generations.md).
// It is zero where the tenant has no etcd.
type EtcdMembers struct {
	// Generation is the one of the certificates that the StatefulSet names, and Ready says that every member runs it and is ready.
	Generation int
	Ready      bool
}

// Run says whether every member runs the generation, so that none runs an older one.
func (m EtcdMembers) Run(generation int) bool {
	return m.Generation == 0 || m.Ready && m.Generation == generation
}

// MayRoll says whether the generation after this one, whose certificates end then, may come now.
func (m EtcdMembers) MayRoll(generation int, ends, now time.Time) bool {
	return m.Run(generation) || !now.Before(ends)
}

// BucketFails says that no snapshot of the tenant's etcd reaches its bucket.
func BucketFails(cp *lodiav1alpha1.ControlPlane) bool {
	backup := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionBackupReady)
	return backup != nil && backup.Reason == lodiav1alpha1.ReasonBackupFailed
}
