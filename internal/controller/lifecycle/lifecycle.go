// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle is the Lifecycle controller.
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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/statusapply"
	"go.lodia.io/lodia/internal/versions"
)

const (
	Name         = "lifecycle"
	FieldManager = "lodia/" + Name
)

// readiness is what Ready is made of, in the order its reason is taken from.
// In gateway mode RoutesReady comes first, and so does LoadBalancerReady in
// loadBalancer mode without endpoint.loadBalancer.host, and while the endpoint
// is not published without endpoint.loadBalancer.konnectivity.host, when
// konnectivity's load balancer holds up the build: what stops the routes or a
// load balancer causes what the others report then, a wait for the endpoint
// or a failed probe. Otherwise the load balancers hold up nothing but
// reachability, so LoadBalancerReady comes just before Reachable and hides no
// refusal that stops the build.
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
	case e.LoadBalancer != nil && (e.LoadBalancer.Host == "" || cp.Status.Endpoint == (lodiav1alpha1.EndpointStatus{}) && e.LoadBalancer.KonnectivityHost() == ""):
		return slices.Concat([]string{lodiav1alpha1.ConditionLoadBalancerReady}, build, reach)
	case e.LoadBalancer != nil:
		return slices.Concat(build, []string{lodiav1alpha1.ConditionLoadBalancerReady}, reach)
	}
	return slices.Concat(build, reach)
}

type Reconciler struct {
	client.Client
	// Reader reads the ControlPlane as the API server holds it, before a write,
	// and the fleet before a slot is taken until a grant has shown in the cache.
	Reader client.Reader
	// Events records the transitions of the conditions it writes;
	// SetupWithManager sets it.
	Events events.EventRecorder
	Clock  clock.PassiveClock
	// Revision is the running operator revision, which Lifecycle grants by the
	// rules of docs/decisions/upgrades-and-maintenance-windows.md.
	Revision string
	// MaxConcurrentRollouts is how many tenants hold a slot of the fleet.
	MaxConcurrentRollouts int
	// Settling is how long a change Lodia started keeps its slot once it has
	// rolled out.
	Settling time.Duration
	// MaxConcurrentRehearsals is fleet.maxConcurrentRehearsals: 0 takes a
	// minor step from its preflight to its Backup with no rehearsal.
	MaxConcurrentRehearsals int

	slots fence.Fence
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
		For(&lodiav1alpha1.ControlPlane{}).
		Watches(&lodiav1alpha1.Backup{}, handler.EnqueueRequestsFromMapFunc(backupsOwner)).
		Watches(&lodiav1alpha1.DatastoreClass{}, handler.EnqueueRequestsFromMapFunc(r.controlPlanesOn)).
		Complete(r)
}

func backupsOwner(_ context.Context, obj client.Object) []reconcile.Request {
	backup := obj.(*lodiav1alpha1.Backup)
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: backup.Namespace, Name: backup.Spec.ControlPlaneRef.Name}}}
}

// controlPlanesOn maps a DatastoreClass to the ControlPlanes whose Etcd runs
// it, as status.datastore.class names it: an edit of it is pending for them
// alone.
func (r *Reconciler) controlPlanesOn(ctx context.Context, class client.Object) []reconcile.Request {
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

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=backups,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=lodia.io,resources=datastoreclasses,verbs=list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile decides from the cached object and, when that decision changes
// something, from the object as the API server holds it, comparing the write
// with that copy: a pass on a cache behind Lifecycle's own write would undo it
// (docs/decisions/independent-controllers.md). A decision that takes a slot
// of the fleet, counted from the cache, is made again under the fleet's fence
// and written under it, so that two passes never take one slot: from the
// fleet the API server holds until a write under the fence has shown in the
// cache, and from the cache, which then holds every grant, after. A write that
// moves a minor step's target carries the resourceVersion of the copy it was
// decided from, so that an edit made since conflicts and the next pass decides
// at the new generation.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cached := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, cached); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	gathered, err := r.gather(ctx, cached, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	if d := decide(gathered); d.createBackup == "" && !d.differs(cached) {
		return ctrl.Result{RequeueAfter: d.requeue}, nil
	}
	current, err := statusapply.Live(ctx, r.Reader, cached)
	if err != nil {
		return ctrl.Result{}, err
	}
	if gathered, err = r.gather(ctx, current, r.Client); err != nil {
		return ctrl.Result{}, err
	}
	d := decide(gathered)
	fenced := d.takesSlot
	if fenced {
		if err := r.slots.Acquire(ctx); err != nil {
			return ctrl.Result{}, err
		}
		defer r.slots.Release()
		fleet := r.Reader
		if r.slots.Cached() {
			fleet = r.Client
		}
		if gathered, err = r.gather(ctx, current, fleet); err != nil {
			return ctrl.Result{}, err
		}
		d = decide(gathered)
	}
	var lock string
	if d.movesMinor {
		lock = current.ResourceVersion
	}
	version, err := (statusapply.Writer{Client: r.Client, Reader: r.Reader, Manager: FieldManager, Events: r.Events}).ApplyVersion(ctx, current, d.status, d.fieldsDiffer(current), lock)
	if fenced && d.takesSlot {
		written := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: current.Namespace, Name: current.Name, ResourceVersion: version}}
		err = r.slots.Wrote(ctx, r.Client, written, err)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if d.createBackup != "" {
		err := client.IgnoreAlreadyExists(r.Create(ctx, &lodiav1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: d.createBackup, Namespace: current.Namespace},
			Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: current.Name}},
		}))
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: d.requeue}, nil
}

// gather reads what a pass decides from: the Backup of the minor step and the
// DatastoreClass the Etcd runs from the cache, and, while a change is
// pending, the fleet through fleet.
func (r *Reconciler) gather(ctx context.Context, cp *lodiav1alpha1.ControlPlane, fleet client.Reader) (facts, error) {
	f := facts{cp: cp, now: r.Clock.Now(), revision: r.Revision, limit: r.MaxConcurrentRollouts, settling: r.Settling, rehearsals: r.MaxConcurrentRehearsals}
	if minor := backupMinor(cp); minor != "" {
		backup := &lodiav1alpha1.Backup{}
		switch err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.PreUpgradeBackupName(cp.Name, minor, cp.UID)}, backup); {
		case err == nil:
			f.backup = backup
		case !apierrors.IsNotFound(err):
			return f, err
		}
	}
	if running := runningClass(cp); running != nil {
		class := &lodiav1alpha1.DatastoreClass{}
		switch err := r.Get(ctx, client.ObjectKey{Name: running.Name}, class); {
		case err == nil:
			f.class = lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: class.Generation}
		case !apierrors.IsNotFound(err):
			return f, err
		}
	}
	if cp.DeletionTimestamp.IsZero() && !ptr.Deref(cp.Spec.Paused, false) && f.pending(f.versionChange()).any() {
		list := &lodiav1alpha1.ControlPlaneList{}
		if err := fleet.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
			return f, err
		}
		f.fleet = fleetOf(list.Items, cp, f.now)
	}
	return f, nil
}

// oldestReported is the oldest version the three components and the addons
// report, and empty until all four do.
func oldestReported(cp *lodiav1alpha1.ControlPlane) string {
	var reported []string
	if c := cp.Status.Components; c != nil {
		for _, component := range []lodiav1alpha1.ComponentStatus{c.APIServer.ComponentStatus, c.ControllerManager, c.Scheduler} {
			if component != (lodiav1alpha1.ComponentStatus{}) {
				reported = append(reported, component.Version)
			}
		}
	}
	if a := cp.Status.Addons; a != nil {
		reported = append(reported, a.Version)
	}
	if len(reported) < 4 {
		return ""
	}
	oldest, _ := versions.Oldest(reported...)
	return oldest
}

// rollingOut names what status.components and status.datastore.members count
// as not updated; a count of updated not reported yet is a spec its writer's
// controller has not observed, or a Deployment that is gone.
func rollingOut(cp *lodiav1alpha1.ControlPlane) []string {
	type rollout struct {
		name, unit string
		count      lodiav1alpha1.RolloutCount
	}
	var counts []rollout
	if c := cp.Status.Components; c != nil {
		for _, component := range []struct {
			name   string
			status lodiav1alpha1.ComponentStatus
		}{{"kube-apiserver", c.APIServer.ComponentStatus}, {"kube-controller-manager", c.ControllerManager}, {"kube-scheduler", c.Scheduler}} {
			if component.status != (lodiav1alpha1.ComponentStatus{}) {
				counts = append(counts, rollout{component.name, "replicas", component.status.RolloutCount})
			}
		}
	}
	if d := cp.Status.Datastore; len(d.Endpoints) > 0 {
		counts = append(counts, rollout{"etcd", "members", d.Members})
	}
	var rolling []string
	for _, c := range counts {
		switch {
		case c.count.Updated == nil:
			rolling = append(rolling, fmt.Sprintf("%s: its updated %s are not reported yet", c.name, c.unit))
		case *c.count.Updated < ptr.Deref(c.count.Total, 0):
			rolling = append(rolling, fmt.Sprintf("%s: %d of %d %s updated", c.name, *c.count.Updated, ptr.Deref(c.count.Total, 0), c.unit))
		}
	}
	return rolling
}

// issuerStep names a change of ServiceAccount issuer under way, an entry of
// status.serviceAccount.issuers after the first without stoppedSigningTime,
// which Workloads takes in two rollouts and stamps once the second is done.
func issuerStep(cp *lodiav1alpha1.ControlPlane) []string {
	issuers := cp.Status.ServiceAccount.Issuers
	var stepping []string
	for i := 1; i < len(issuers); i++ {
		if issuers[i].StoppedSigningTime == nil {
			stepping = append(stepping, issuers[i].URL)
		}
	}
	if len(stepping) == 0 {
		return nil
	}
	return []string{fmt.Sprintf("kube-apiserver: a change of ServiceAccount issuer is under way, %s signing beside %s", issuers[0].URL, strings.Join(stepping, ", "))}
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

// readyOf is the first of inputs that is not True, or else the first True
// with a refusal's reason, since the tenant serves while it stands, one under
// RefusedBeforeHold, which keeps no revision from its grant, after every
// other; its message ends with every other input in trouble, by type and
// reason.
func readyOf(cp *lodiav1alpha1.ControlPlane, inputs []string) *metav1.Condition {
	next := newCondition(cp, lodiav1alpha1.ConditionReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
		strings.Join(inputs[:len(inputs)-1], ", ")+" and "+inputs[len(inputs)-1]+" are True")
	first := slices.IndexFunc(inputs, func(conditionType string) bool {
		c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
		return c == nil || c.Status != metav1.ConditionTrue
	})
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

// troubled says whether c reports something to fix: it is not True, or True
// under a refusal.
func troubled(c *metav1.Condition) bool {
	return c != nil && (c.Status != metav1.ConditionTrue || slices.Contains(refusals, c.Reason))
}

// named is c's message after its type.
func named(c *metav1.Condition) string {
	if c.Message == "" {
		return c.Type
	}
	return c.Type + ": " + c.Message
}

// oldest is what Ready describes, so that Ready True at the object's
// generation means every change is taken up.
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
