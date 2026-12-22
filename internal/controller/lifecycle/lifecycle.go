// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle decides what a ControlPlane may run and says how it stands, for the builder in internal/controller/controlplane.
package lifecycle

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/statuswrite"
)

// readiness is what Ready is made of, in the order its reason is taken from: a cause comes before what it brings about.
func readiness(cp *lodiav1alpha1.ControlPlane) []string {
	build := []string{
		lodiav1alpha1.ConditionCertificatesReady,
		lodiav1alpha1.ConditionDatastoreReady,
		lodiav1alpha1.ConditionAPIServerReady,
		lodiav1alpha1.ConditionAccessReady,
		lodiav1alpha1.ConditionAddonsApplied,
	}
	reach := []string{lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading}
	switch e := cp.Spec.Endpoint; {
	case e.Gateway != (lodiav1alpha1.GatewayEndpoint{}):
		return slices.Concat([]string{lodiav1alpha1.ConditionRoutesReady}, build, reach)
	// Without a host in the spec the endpoint waits for the load balancer's address, and the build for the endpoint.
	case e.LoadBalancer != nil && (e.LoadBalancer.Host == "" || cp.Status.Endpoint == (lodiav1alpha1.EndpointStatus{}) && e.LoadBalancer.KonnectivityHost() == ""):
		return slices.Concat([]string{lodiav1alpha1.ConditionLoadBalancerReady}, build, reach)
	// Otherwise it holds up nothing but Reachable, and comes just before that, to hide no refusal that stops the build.
	case e.LoadBalancer != nil:
		return slices.Concat(build, []string{lodiav1alpha1.ConditionLoadBalancerReady}, reach)
	}
	return slices.Concat(build, reach)
}

// Decider decides over a copy of a ControlPlane, and writes the decision.
type Decider struct {
	client.Client
	// Reader must not be a cache.
	Reader client.Reader
	Events events.EventRecorder
	Clock  clock.PassiveClock
	// Manager is the field manager of every write.
	Manager string
	// Revision is the running operator's (docs/decisions/release-by-grant.md).
	Revision              string
	MaxConcurrentRollouts int
	// Settling is how long a change keeps its slot once it has rolled out.
	Settling time.Duration
	// MaxConcurrentRehearsals at 0 means that no minor step is rehearsed.
	MaxConcurrentRehearsals int

	slots fence.Fence
}

// Watch has b watch what a decision reads beside the ControlPlane itself.
func (r *Decider) Watch(b *builder.Builder) {
	b.Watches(&lodiav1alpha1.Backup{}, handler.EnqueueRequestsFromMapFunc(backupsOwner)).
		Watches(&lodiav1alpha1.DatastoreClass{}, handler.EnqueueRequestsFromMapFunc(r.controlPlanesOn))
}

func backupsOwner(_ context.Context, obj client.Object) []reconcile.Request {
	backup := obj.(*lodiav1alpha1.Backup)
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: backup.Namespace, Name: backup.Spec.ControlPlaneRef.Name}}}
}

// controlPlanesOn goes by the class that an Etcd runs, since an edit of it is pending for those tenants alone.
func (r *Decider) controlPlanesOn(ctx context.Context, class client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes of a DatastoreClass", "class", class.GetName())
		return nil
	}
	var requests []reconcile.Request
	for i := range list.Items {
		if running := runningClass(&list.Items[i]); running != nil && running.Name == class.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return requests
}

// Decide decides over cp, with the Deployments of its components as rollouts has them.
// A decision that takes a slot of the fleet holds the fence until Write.
// While the fleet cannot be read a change waits as for a slot, and the error comes beside the decision.
// Any other error comes without one.
func (r *Decider) Decide(ctx context.Context, cp *lodiav1alpha1.ControlPlane, rollouts map[string]workloads.Rollout) (*Decision, error) {
	f := facts{cp: cp, rollouts: rollouts, now: r.Clock.Now(), revision: r.Revision, limit: r.MaxConcurrentRollouts, settling: r.Settling, rehearsals: r.MaxConcurrentRehearsals}
	if err := r.gather(ctx, &f); err != nil {
		return nil, err
	}
	err := r.readFleet(ctx, &f, r.Client)
	d := decide(f)
	if !d.takesSlot {
		return d, err
	}
	// Counted again under the fence, so that two passes never take one slot.
	if err := r.slots.Acquire(ctx); err != nil {
		f.unread = true
		return decide(f), fmt.Errorf("wait for the fence of the fleet's slots: %w", err)
	}
	taken := false
	// Deferred for a panic, which controller-runtime recovers: the fence would stay taken for good.
	defer func() {
		if !taken {
			r.slots.Release()
		}
	}()
	fleet := r.Reader
	if r.slots.Cached() {
		fleet = r.Client
	}
	f.now = r.Clock.Now()
	err = r.readFleet(ctx, &f, fleet)
	d = decide(f)
	taken = d.takesSlot
	return d, err
}

// Write writes d over cp, the copy that it was decided on, and before it what found puts there.
// The conflict of its lock is for consistency.ComeBack.
func (r *Decider) Write(ctx context.Context, cp *lodiav1alpha1.ControlPlane, found func(next *lodiav1alpha1.ControlPlane), d *Decision) error {
	if d.takesSlot {
		defer r.slots.Release()
	}
	written, err := statuswrite.Write(ctx, statuswrite.Writer{Client: r.Client, Manager: r.Manager, Events: r.Events}, cp, func(next *lodiav1alpha1.ControlPlane) {
		found(next)
		d.set(next)
	})
	if d.takesSlot {
		err = r.slots.Wrote(ctx, r.Client, written, err)
	}
	return err
}

func (r *Decider) gather(ctx context.Context, f *facts) error {
	cp := f.cp
	if minor := f.backupMinor(); minor != "" {
		backup := &lodiav1alpha1.Backup{}
		switch err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.PreUpgradeBackupName(cp.Name, minor, cp.UID)}, backup); {
		case err == nil:
			f.backup = backup
		case !apierrors.IsNotFound(err):
			return err
		}
	}
	if running := runningClass(cp); running != nil {
		class := &lodiav1alpha1.DatastoreClass{}
		switch err := r.Get(ctx, client.ObjectKey{Name: running.Name}, class); {
		case err == nil:
			f.class = lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: class.Generation}
		case !apierrors.IsNotFound(err):
			return err
		}
	}
	return nil
}

func (r *Decider) readFleet(ctx context.Context, f *facts, fleet client.Reader) error {
	if !f.cp.DeletionTimestamp.IsZero() || ptr.Deref(f.cp.Spec.Paused, false) || !f.pending(f.versionChange()).any() {
		return nil
	}
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := fleet.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		f.unread = true
		return fmt.Errorf("read the fleet's slots: %w", err)
	}
	f.fleet = fleetOf(list.Items, f.cp, f.now)
	return nil
}

func lagging(cp *lodiav1alpha1.ControlPlane) []string {
	var lag []string
	for _, conditionType := range readiness(cp) {
		if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); c != nil && c.ObservedGeneration < cp.Generation {
			lag = append(lag, fmt.Sprintf("%s at %d", conditionType, c.ObservedGeneration))
		}
	}
	return lag
}

func ready(cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	return readyOf(cp, readiness(cp))
}

func readyOf(cp *lodiav1alpha1.ControlPlane, inputs []string) *metav1.Condition {
	next := newCondition(cp, lodiav1alpha1.ConditionReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
		strings.Join(inputs[:len(inputs)-1], ", ")+" and "+inputs[len(inputs)-1]+" are True")
	first := slices.IndexFunc(inputs, func(conditionType string) bool {
		c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
		return c == nil || c.Status != metav1.ConditionTrue
	})
	// With every input True a refusal gives the reason, RefusedBeforeHold last, since it keeps no release from its grant.
	if first < 0 {
		first = slices.IndexFunc(inputs, func(conditionType string) bool {
			c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
			return troubled(c) && c.Reason != lodiav1alpha1.ReasonRefusedBeforeHold
		})
	}
	if first < 0 {
		first = slices.IndexFunc(inputs, func(conditionType string) bool {
			return troubled(meta.FindStatusCondition(cp.Status.Conditions, conditionType))
		})
	}
	if first >= 0 {
		if c := meta.FindStatusCondition(cp.Status.Conditions, inputs[first]); c == nil {
			next = newCondition(cp, lodiav1alpha1.ConditionReady, metav1.ConditionUnknown, lodiav1alpha1.ReasonLatestGenerationNotObserved,
				fmt.Sprintf("%s is not reported for generation %d", inputs[first], cp.Generation))
		} else {
			next = newCondition(cp, lodiav1alpha1.ConditionReady, c.Status, c.Reason, named(c))
		}
	}
	var also []string
	for i, conditionType := range inputs {
		if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); i != first && troubled(c) {
			also = append(also, fmt.Sprintf("%s (%s)", conditionType, c.Reason))
		}
	}
	if len(also) > 0 {
		next.Message += "; also " + strings.Join(also, ", ")
	}
	next.ObservedGeneration = oldest(cp)
	return next
}

func troubled(c *metav1.Condition) bool {
	return c != nil && (c.Status != metav1.ConditionTrue || slices.Contains(refusals, c.Reason))
}

func named(c *metav1.Condition) string {
	if c.Message == "" {
		return c.Type
	}
	return c.Type + ": " + c.Message
}

// oldest is the generation that Ready describes, so that Ready True at the object's own means that every change is taken up.
func oldest(cp *lodiav1alpha1.ControlPlane) int64 {
	generation := cp.Generation
	for _, conditionType := range readiness(cp) {
		c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
		if c == nil {
			return cp.Generation
		}
		generation = min(generation, c.ObservedGeneration)
	}
	return generation
}

func observed(cp *lodiav1alpha1.ControlPlane) bool {
	return !slices.ContainsFunc(readiness(cp), func(conditionType string) bool {
		c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
		return c == nil || c.ObservedGeneration != cp.Generation
	})
}

func newCondition(cp *lodiav1alpha1.ControlPlane, conditionType string, status metav1.ConditionStatus, reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionType, Status: status, Reason: reason, Message: message, ObservedGeneration: cp.Generation}
}
