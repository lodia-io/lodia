// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"fmt"
	"strconv"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/robfig/cron/v3"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Saved is when the newest snapshot was saved.
type Saved struct {
	// At is zero while the etcd has no snapshot Lease.
	At time.Time
	// None is set where At is the creation of the Lease, which comes with the store, since nothing is saved yet.
	None bool
	// Revision is the highest that a snapshot ever held, 0 without one. An etcd that lost its volume since can be at a lower one.
	Revision int64
}

// Saved reads the times and the holders of the two snapshot Leases.
// The full one's is the time of the last full snapshot (etcd-backup-restore@v0.46.0 pkg/health/heartbeat/heartbeat.go#L203-L216).
// The delta's is renewed after each period, with nothing to save, too (pkg/snapshot/snapshotter/snapshotter.go#L688-L699).
// Their holders are the last revisions of the newest full snapshot and of the newest delta (pkg/health/heartbeat/heartbeat.go#L218-L222, #L266-L283).
// The cache does not hold them, so reader must not be it.
func (e *Engine) Saved(ctx context.Context, reader client.Reader, s *Store) (Saved, error) {
	full, err := e.lease(ctx, reader, s, druidv1alpha1.GetFullSnapshotLeaseName(s.etcd.ObjectMeta))
	if err != nil {
		return Saved{}, err
	}
	delta, err := e.lease(ctx, reader, s, druidv1alpha1.GetDeltaSnapshotLeaseName(s.etcd.ObjectMeta))
	if err != nil {
		return Saved{}, err
	}
	saved := Saved{}
	for _, lease := range []*coordinationv1.Lease{full, delta} {
		if lease == nil {
			continue
		}
		if lease.Spec.RenewTime != nil && lease.Spec.RenewTime.After(saved.At) {
			saved.At = lease.Spec.RenewTime.Time
		}
		if revision, err := strconv.ParseInt(ptr.Deref(lease.Spec.HolderIdentity, ""), 10, 64); err == nil {
			saved.Revision = max(saved.Revision, revision)
		}
	}
	if saved.At.IsZero() && full != nil {
		saved.At, saved.None = full.CreationTimestamp.Time, true
	}
	return saved, nil
}

func (e *Engine) lease(ctx context.Context, reader client.Reader, s *Store, name string) (*coordinationv1.Lease, error) {
	lease := &coordinationv1.Lease{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: s.etcd.Namespace, Name: name}, lease); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read Lease %s: %w", name, err)
	}
	return lease, nil
}

// Expected is when a change made at from has to be in the store.
// The sidecar takes deltas for a period of a second and more (etcd-backup-restore@v0.46.0 pkg/snapshot/snapshotter/snapshotter.go#L196-L197).
// Its full snapshots follow the schedule in its pod's time, which is UTC.
func (s *Store) Expected(from time.Time) time.Time {
	const toSave = time.Hour
	backup := s.etcd.Spec.Backup
	if period := backup.DeltaSnapshotPeriod; period != nil && period.Duration >= time.Second {
		return from.Add(max(3*period.Duration, time.Minute))
	}
	// A full snapshot that starts within a minute may hold the change or not, since two clocks differ.
	if schedule, err := cron.ParseStandard(ptr.Deref(backup.FullSnapshotSchedule, "")); err == nil {
		if next := schedule.Next(from.UTC().Add(time.Minute - time.Nanosecond)); !next.IsZero() {
			return next.Add(toSave)
		}
	}
	return from.Add(24*time.Hour + toSave)
}
