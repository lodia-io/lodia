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
	"google.golang.org/grpc"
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

	// workTimeout is for a compaction or a defragmentation, and ends only the wait for a member whose disk hangs:
	// etcd-backup-restore gives a defragmentation eight minutes
	// (etcd-backup-restore@v0.46.0 pkg/types/defragmentation.go#L20-L21).
	workTimeout = 10 * time.Minute

	saveTimeout = time.Minute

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

// SetupWithManager gives a pass no time limit: each of its steps has its own, and those on an etcd of gigabytes take minutes.
func (r *SpaceReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(SpaceName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, RateLimiter: consistency.BackOff()}).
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
	found, err := r.free(ctx, etcd)
	now := r.Clock.Now()
	r.logs.Of(key).Info(ctx, now, "free the full etcd", err, "etcd", etcd.Name())
	// The record says full: another operator may have freed it, and lost what it knew before it asked for the snapshot.
	if found || !known {
		// The restore of a tenant ends with a full snapshot of its own.
		last = recovery{uid: cp.UID, at: now, saved: restores(cp)}
		r.keep(key, last)
	}
	// A pass that lifted the alarm leaves the snapshot to the next one: the first write may arm it again.
	if open := err == nil && !found; !open || last.saved {
		return again, nil
	}
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	if last.saved, err = r.save(ctx, cp, etcd, last.at); err != nil {
		return ctrl.Result{}, err
	}
	r.keep(key, last)
	return again, nil
}

// voter is a member as a pass finds it, which goes on without it once err is set.
type voter struct {
	url    string
	status *clientv3.StatusResponse
	err    error
}

// free says whether it found the etcd full.
// It goes by what the members answer, so a pass may end at any step and a later one goes on.
// A quorum takes writes again without a member that is down or cut off from the others.
// If that one's file is at the quota, its first write arms the alarm again.
func (r *SpaceReconciler) free(ctx context.Context, etcd *etcddruid.Store) (found bool, err error) {
	c, err := r.EtcdClient(ctx, etcd)
	if err != nil {
		return false, err
	}
	defer func() { _ = c.Close() }()
	var list *clientv3.MemberListResponse
	if err := request(ctx, func(ctx context.Context) (err error) {
		list, err = c.MemberList(ctx, clientv3.WithSerializable())
		return err
	}); err != nil {
		return false, fmt.Errorf("list the members: %w", err)
	}
	var voters []*voter
	for _, member := range list.Members {
		if !member.GetIsLearner() && len(member.GetClientURLs()) > 0 {
			voters = append(voters, &voter{url: member.GetClientURLs()[0]})
		}
	}
	answered, err := ask(voters, func(v *voter) (err error) {
		v.status, err = memberStatus(ctx, c, v.url)
		return err
	})
	if err != nil {
		return false, err
	}
	var revision int64
	for _, v := range answered {
		revision, found = max(revision, v.status.Header.GetRevision()), found || full(v.status)
	}
	if !found {
		return false, nil
	}
	compacted, err := ask(voters, func(v *voter) (err error) {
		if err := compact(ctx, c, v.url, revision); err != nil {
			return fmt.Errorf("compact member %s to revision %d: %w", v.url, revision, err)
		}
		v.status, err = memberStatus(ctx, c, v.url)
		return err
	})
	if err != nil {
		return true, err
	}
	quota, freed := etcd.Quota().Value(), true
	for _, v := range compacted {
		switch size, used := v.status.DbSize, v.status.DbSizeInUse; {
		// This figure can be two commits old, and each compaction brings one, so the next passes see it fall.
		case used >= quota/10*9:
			freed = false
		// The member may still run with a smaller quota than this one, so what is free in its file counts, too.
		case size >= quota/10*9, size-used >= quota/10:
			if err := defragment(ctx, c, v.url); err != nil {
				return true, fmt.Errorf("defragment member %s: %w", v.url, err)
			}
		}
	}
	if !freed {
		return true, nil
	}
	// The client Service can still lead to a member that is cut off (etcddruid.Endpoint).
	c.SetEndpoints(compacted[0].url)
	if err := request(ctx, func(ctx context.Context) error {
		_, err := c.AlarmDisarm(ctx, &clientv3.AlarmMember{})
		return err
	}); err != nil {
		return true, fmt.Errorf("disarm the alarm: %w", err)
	}
	return true, nil
}

// ask has the voters do the next step, and returns those that did it and all before, or an error where they are no quorum.
func ask(voters []*voter, step func(*voter) error) ([]*voter, error) {
	var did []*voter
	var errs []error
	for _, v := range voters {
		if v.err == nil {
			v.err = step(v)
		}
		if v.err == nil {
			did = append(did, v)
		} else {
			errs = append(errs, v.err)
		}
	}
	if len(did) <= len(errs) {
		return nil, fmt.Errorf("fewer members than make a quorum: %w", errors.Join(errs...))
	}
	return did, nil
}

// memberStatus fails for a member that names no leader: that one is cut off from the others.
func memberStatus(ctx context.Context, c *clientv3.Client, url string) (status *clientv3.StatusResponse, err error) {
	if err := request(ctx, func(ctx context.Context) (err error) {
		status, err = c.Status(ctx, url)
		return err
	}); err != nil {
		return nil, fmt.Errorf("read the status of member %s: %w", url, err)
	}
	if status.Leader == 0 {
		return nil, fmt.Errorf("member %s names no leader", url)
	}
	return status, nil
}

// compact returns once the member itself has removed what lies under revision.
// Another has only agreed to: a member answers ErrCompacted after its own earlier compactions
// (etcd@v3.5.27 server/mvcc/kvstore.go#L204-L235).
// A compaction that is cut off goes on in the member, and the next pass, at a newer revision, would queue another scan of all keys behind it
// (server/mvcc/kvstore.go#L247-L273, kvstore_compaction.go#L45-L99).
func compact(ctx context.Context, c *clientv3.Client, url string, revision int64) error {
	err := work(ctx, c, url, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := etcdserverpb.NewKVClient(conn).Compact(ctx, &etcdserverpb.CompactionRequest{Revision: revision, Physical: true})
		return err
	})
	if errors.Is(err, rpctypes.ErrCompacted) {
		return nil
	}
	return err
}

func defragment(ctx context.Context, c *clientv3.Client, url string) error {
	return work(ctx, c, url, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := etcdserverpb.NewMaintenanceClient(conn).Defragment(ctx, &etcdserverpb.DefragmentRequest{})
		return err
	})
}

// work waits for the member for as long as it works, but not for one that is gone, as the client's own calls would
// (etcd@v3.7.5 client/v3/options.go#L25-L29).
// A member without a leader refuses it at once.
// Else it would give up a compaction after seven seconds, and the client would ask it up to a hundred times
// (etcd@v3.5.27 server/config/config.go#L311-L315, etcd@v3.7.5 client/v3/retry_interceptor.go#L54-L83).
func work(ctx context.Context, c *clientv3.Client, url string, call func(context.Context, *grpc.ClientConn) error) error {
	conn, err := c.Dial(url)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(clientv3.WithRequireLeader(ctx), workTimeout)
	defer cancel()
	return rpctypes.Error(call(ctx, conn))
}

// save asks for a full snapshot until one is taken: a restore of one from before the recovery comes back full.
// etcd-druid rejects a task beside another of the Etcd
// (etcd-druid@v0.40.1 internal/controller/etcdopstask/reconcile_task.go#L101-L117),
// and a sidecar that has just started fails one until it has taken its own first snapshot
// (etcd-backup-restore@v0.46.0 pkg/snapshot/snapshotter/snapshotter.go#L206-L210).
func (r *SpaceReconciler) save(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, at time.Time) (bool, error) {
	if etcd.Snapshots() == nil {
		return true, nil
	}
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
