// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/wake"
)

const (
	SpaceName         = "datastore-space"
	SpaceFieldManager = "lodia/" + SpaceName

	spaceAgain = 10 * time.Second

	// freedTaskPrefix stands before a UID and the second of the recovery.
	freedTaskPrefix = "freed-"
)

// SpaceReconciler has an etcd that stopped at its quota take writes again (docs/decisions/free-a-full-etcd.md).
// Its passes go on while DatastoreReady names the full etcd, and until the store holds a full snapshot from after the recovery.
type SpaceReconciler struct {
	client.Client
	Record     *consistency.Record
	Druid      *etcddruid.Engine
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock

	mu         sync.Mutex
	recoveries map[types.NamespacedName]recovery
	logs       faillog.Logs
}

// recovery is of the last time that an etcd was found full.
type recovery struct {
	uid types.UID
	at  time.Time
	// saved says that the store needs no snapshot from after it any more.
	saved bool
}

func (r *SpaceReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(SpaceName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(wake.On(spaceReads, spaceWakes))).
		Complete(r)
}

func spaceReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Restore = cp.Status.Restore
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.Reason})
	return c
}

func spaceWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcdopstasks,verbs=get;list;watch;create;delete

func (r *SpaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	key := req.NamespacedName
	ctx, begins, err := r.Record.Begin(ctx, key)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, key, stored); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(key)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := spaceReads(stored)
	last, known := r.last(key, cp.UID)
	switch {
	case !cp.DeletionTimestamp.IsZero(), !recordedFull(cp) && (!known || last.saved):
		r.forget(key)
		return ctrl.Result{}, nil
	case ptr.Deref(cp.Spec.Paused, false):
		return ctrl.Result{}, nil
	}
	etcd, err := r.Druid.Get(ctx, r.Client, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	again := ctrl.Result{RequeueAfter: spaceAgain}
	if etcd == nil || !etcd.ControlledBy(cp) {
		return again, nil
	}
	now := r.Clock.Now()
	found, freed, err := r.free(ctx, etcd)
	r.logs.Of(key).Info(ctx, now, "free the full etcd", err, "etcd", etcd.Name())
	// The record says full: another operator may have freed it, and lost what it knew before it asked for the snapshot.
	if found || !known {
		// The restore of a tenant ends with a full snapshot of its own.
		last = recovery{uid: cp.UID, at: now, saved: etcd.Snapshots() == nil || restores(cp)}
		r.keep(key, last)
	}
	if !freed || last.saved {
		return again, nil
	}
	if last.saved, err = r.save(ctx, cp, etcd, last.at); err != nil {
		return ctrl.Result{}, err
	}
	r.keep(key, last)
	return again, nil
}

// free returns whether it found the etcd full, and whether that takes writes now.
// It goes by what the members answer, so a pass may end at any step and a later one goes on.
// It leaves out a member that does not answer, as one that is defragmented does not: the others take writes again without it.
// If that one's file is at the quota once it is back, its first write arms the alarm again.
func (r *SpaceReconciler) free(ctx context.Context, etcd *etcddruid.Store) (found, freed bool, err error) {
	c, err := r.EtcdClient(ctx, etcd)
	if err != nil {
		return false, false, err
	}
	defer func() { _ = c.Close() }()
	list, err := c.MemberList(ctx, clientv3.WithSerializable())
	if err != nil {
		return false, false, fmt.Errorf("list the members: %w", err)
	}
	var (
		urls     []string
		silent   []error
		revision int64
	)
	for _, member := range list.Members {
		if member.GetIsLearner() || len(member.GetClientURLs()) == 0 {
			continue
		}
		url := member.GetClientURLs()[0]
		status, err := memberStatus(ctx, c, url)
		if err != nil {
			silent = append(silent, err)
			continue
		}
		urls, revision, found = append(urls, url), max(revision, status.Header.GetRevision()), found || full(status)
	}
	if len(urls) <= len(silent) {
		return found, false, fmt.Errorf("fewer members answer than make a quorum: %w", errors.Join(silent...))
	}
	if !found {
		return false, true, nil
	}
	freed, enough := true, etcd.Quota().Value()/10*9
	for _, url := range urls {
		if err := compact(ctx, c, url, revision); err != nil {
			return true, false, fmt.Errorf("compact member %s to revision %d: %w", url, revision, err)
		}
		status, err := memberStatus(ctx, c, url)
		if err != nil {
			return true, false, err
		}
		switch {
		case status.DbSize < enough:
		// This figure can be two commits old, and each compaction brings one, so the next passes see it fall.
		case status.DbSizeInUse >= enough:
			freed = false
		default:
			if _, err := c.Defragment(ctx, url); err != nil {
				return true, false, fmt.Errorf("defragment member %s: %w", url, err)
			}
		}
	}
	if !freed {
		return true, false, nil
	}
	if _, err := c.AlarmDisarm(ctx, &clientv3.AlarmMember{}); err != nil {
		return true, false, fmt.Errorf("disarm the alarm: %w", err)
	}
	return true, true, nil
}

func memberStatus(ctx context.Context, c *clientv3.Client, url string) (*clientv3.StatusResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, etcdRequestTimeout)
	defer cancel()
	status, err := c.Status(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("read the status of member %s: %w", url, err)
	}
	return status, nil
}

// compact returns once the member itself has removed what lies under revision.
// Another has only agreed to: a member answers ErrCompacted after its own earlier compactions
// (etcd@v3.5.27 server/mvcc/kvstore.go#L204-L235).
func compact(ctx context.Context, c *clientv3.Client, url string, revision int64) error {
	conn, err := c.Dial(url)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	_, err = etcdserverpb.NewKVClient(conn).Compact(ctx, &etcdserverpb.CompactionRequest{Revision: revision, Physical: true})
	if err = rpctypes.Error(err); errors.Is(err, rpctypes.ErrCompacted) {
		return nil
	}
	return err
}

// save asks for a full snapshot until one is taken: a restore of one from before the recovery comes back full.
// etcd-druid rejects a task beside another of the Etcd
// (etcd-druid@v0.40.1 internal/controller/etcdopstask/reconcile_task.go#L101-L117),
// and a sidecar that has just started fails one until it has taken its own first snapshot
// (etcd-backup-restore@v0.46.0 pkg/snapshot/snapshotter/snapshotter.go#L206-L210).
func (r *SpaceReconciler) save(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, at time.Time) (bool, error) {
	meta := ownTaskMeta(cp, fmt.Sprintf("%s%s-%d", freedTaskPrefix, cp.UID, at.Unix()))
	task, err := r.Druid.SnapshotOf(ctx, r.Client, client.ObjectKey{Namespace: meta.Namespace, Name: meta.Name})
	switch {
	case err != nil:
		return false, err
	case task == nil && etcd.NoSnapshotYet() == "":
		return false, r.Druid.FullSnapshot(ctx, r.Client, SpaceFieldManager, meta, etcd)
	case task == nil || !task.Ended():
		return false, nil
	case task.Succeeded():
		return true, nil
	}
	_, _, err = r.Druid.Resend(ctx, r.Client, r.Clock.Now(), task, at)
	return false, err
}

func (r *SpaceReconciler) last(key types.NamespacedName, uid types.UID) (recovery, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	last, known := r.recoveries[key]
	return last, known && last.uid == uid
}

func (r *SpaceReconciler) keep(key types.NamespacedName, last recovery) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.recoveries == nil {
		r.recoveries = map[types.NamespacedName]recovery{}
	}
	r.recoveries[key] = last
}

func (r *SpaceReconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.recoveries, key)
	r.logs.Forget(key)
}
