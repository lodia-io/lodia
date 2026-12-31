// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package tenant is the Tenant controller.
package tenant

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/tenantclient"
	"go.lodia.io/lodia/internal/wake"
)

const (
	Name         = "tenant"
	FieldManager = "lodia/" + Name
)

// noAccess is the addons' wait for the access, whatever AccessReady says of it.
const noAccess = "AccessReady is not True for this generation"

// owned are the conditions that Tenant writes.
var owned = []string{lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable}

type Reconciler struct {
	client.Client
	// Reader reads past the cache.
	Reader client.Reader
	Record *consistency.Record
	// Secrets reads copies (internal/secretcache), since the cache drops the data.
	Secrets client.Reader
	Events  events.EventRecorder
	Clock   clock.PassiveClock
	// ApplyPeriod brings the next pass where no event does: for what changes inside the tenant, and for a Secret that is missing or not this ControlPlane's.
	ApplyPeriod time.Duration
	ExecImage   string
	// Revision is the running operator's.
	Revision string
	// Dial is for tests: envtest has no DNS for the tenant's Service.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)

	mu      sync.Mutex
	clients *tenantclient.Clients
	// One pass at a time uses the record of a tenant, so mu is for the map alone.
	records map[types.NamespacedName]*record
	logs    faillog.Logs
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(tenantWatch)).
		Complete(r)
}

var tenantWatch = wake.On(tenantReads, tenantWakes)

func tenantReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	if target := cp.Status.Target; target != nil {
		c.Status.Target = &lodiav1alpha1.Target{Version: target.Version, OperatorRevision: target.OperatorRevision}
	}
	if components := cp.Status.Components; components != nil {
		c.Status.Components = &lodiav1alpha1.ComponentsStatus{
			APIServer:         lodiav1alpha1.ComponentStatus{Version: components.APIServer.Version, RestartTime: components.APIServer.RestartTime.DeepCopy()},
			ControllerManager: lodiav1alpha1.ComponentStatus{Version: components.ControllerManager.Version, RestartTime: components.ControllerManager.RestartTime.DeepCopy()},
			Scheduler:         lodiav1alpha1.ComponentStatus{Version: components.Scheduler.Version},
		}
	}
	// It only wakes: a member restored from an old snapshot has lost what Tenant wrote last, and may have brought old copies of the CAs back.
	c.Status.MemberRestore.CompletionTime = cp.Status.MemberRestore.CompletionTime.DeepCopy()
	c.Status.Endpoint = cp.Status.Endpoint
	if addons := cp.Status.Addons; addons != nil {
		c.Status.Addons = &lodiav1alpha1.AddonsStatus{Rendered: lodiav1alpha1.Rendered{Version: addons.Version}, Endpoint: addons.Endpoint, ClusterCATime: addons.ClusterCATime.DeepCopy(), TunnelClient: *addons.TunnelClient.DeepCopy()}
	}
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{
		lodiav1alpha1.ConditionAPIServerReady:  wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionAccessReady:     wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionAddonsApplied:   wake.Status | wake.Reason | wake.ObservedGeneration,
		lodiav1alpha1.ConditionAddonsAvailable: wake.Status | wake.Reason | wake.ObservedGeneration,
	})
	return c
}

func tenantWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	// Only Tenant writes status.addons and its own conditions, and no pass that changes one leaves its next step to that event.
	// It goes on with what it wrote, or ends with an error, a time to come back, or a wait for a field that stays here.
	c.Status.Addons = nil
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{lodiav1alpha1.ConditionAPIServerReady: wake.Status | wake.ObservedGeneration})
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	ctx, begins, err := r.Record.Begin(ctx, req.NamespacedName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, stored); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := tenantReads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		return ctrl.Result{}, nil
	}
	var undelivered *failure
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		if undelivered, err = r.deliverTunnelClient(ctx, cp, stored); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionAPIServerReady) {
		access := waiting(cp, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ReasonWaitingForAPIServer, "APIServerReady is not True for this generation")
		if err := r.wait(ctx, cp, stored, lodiav1alpha1.ReasonWaitingForAccess, noAccess, access); err != nil {
			return ctrl.Result{}, err
		}
		if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
			return ctrl.Result{RequeueAfter: r.ApplyPeriod}, nil
		}
		return ctrl.Result{}, nil
	}
	bundle, kubeconfig, tunnelClient, unusable, err := r.credentials(ctx, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if unusable != "" {
		var access *metav1.Condition
		if previous(cp, lodiav1alpha1.ConditionAccessReady).Status != metav1.ConditionTrue {
			access = waiting(cp, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ReasonWaitingForCertificates, unusable)
		}
		if err := r.wait(ctx, cp, stored, lodiav1alpha1.ReasonWaitingForAccess, unusable, access); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: r.ApplyPeriod}, nil
	}
	trust, err := r.trust(ctx, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	tenant, err := r.reach(client.ObjectKeyFromObject(cp), kubeconfig)
	if err != nil {
		return ctrl.Result{}, err
	}
	access, look, refused, unanswered := r.access(ctx, cp, tenant, kubeconfig, trust)
	// Before the addons, since Health and the components' credentials wait for AccessReady, and a rotation for the stamp.
	err = r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{TrustTime: look.stamp}, access)
	// The addons are not Applying where the access got no answer, since that says that an apply of theirs has stopped half-way.
	// The builder ends it with a release at once, outside the window and without a slot.
	switch {
	case err != nil:
	case !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionAccessReady):
		err = r.wait(ctx, cp, stored, lodiav1alpha1.ReasonWaitingForAccess, noAccess, nil)
	case unanswered == nil:
		result, err = r.addons(ctx, cp, stored, tenant, bundle, tunnelClient, undelivered)
	}
	if err := errors.Join(joined(refused), unanswered, err); err != nil {
		return ctrl.Result{}, err
	}
	if look.missing {
		result.RequeueAfter = r.ApplyPeriod
	}
	return result, nil
}

func (r *Reconciler) addons(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, tenant tenantAPI, bundle, tunnelClient *corev1.Secret, undelivered *failure) (ctrl.Result, error) {
	applied, available := previous(cp, lodiav1alpha1.ConditionAddonsApplied), previous(cp, lodiav1alpha1.ConditionAddonsAvailable)
	if reason, message := waitsFor(cp); message != "" {
		return ctrl.Result{}, r.wait(ctx, cp, stored, reason, message, nil)
	}
	held := cp.Status.Target.OperatorRevision != r.Revision
	v, outside, err := newValues(cp, bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		return ctrl.Result{}, err
	}
	if outside != "" && !held {
		return ctrl.Result{}, r.wait(ctx, cp, stored, lodiav1alpha1.ReasonWaitingForTarget, outside, nil)
	}
	var objects []*unstructured.Unstructured
	if outside == "" {
		v.ExecImage, v.tunnelCert, v.tunnelKey = r.ExecImage, tunnelClient.Data[corev1.TLSCertKey], tunnelClient.Data[corev1.TLSPrivateKeyKey]
		if objects, err = render(v); err != nil {
			return ctrl.Result{}, err
		}
	}
	if held {
		unshared, err := r.shareClusterCA(ctx, cp, stored, tenant, bundle)
		if err != nil {
			return ctrl.Result{}, err
		}
		refused := slices.DeleteFunc([]*failure{undelivered, unshared}, func(f *failure) bool { return f == nil })
		return r.hold(ctx, cp, stored, tenant, objects, applied, available, refused)
	}

	reported := ptr.Deref(cp.Status.Addons, lodiav1alpha1.AddonsStatus{})
	clusterCA, signed, applyErr := clusterCATime(ctx, cp, tenant, bundle)
	if applyErr == nil && !signed && reported.Endpoint == cp.Status.Endpoint {
		applyErr = tenant.keepClusterInfo(ctx, v.clusterInfo)
	}
	var others []foreignObject
	var refused []*failure
	var written []entry
	if applyErr == nil {
		others, refused, written, applyErr = applyInventory(ctx, tenant, objects)
	}
	var rolled metav1.Condition
	var rolloutErr error
	_, _, answered := outcome(applyErr)
	read := applyErr == nil || answered
	if read {
		rolled, rolloutErr = rollout(ctx, tenant, cp, entriesOf(objects), others)
	}
	syncErr := errors.Join(joined(refused), applyErr, rolloutErr)
	var found *metav1.Condition
	switch reason, message, answered := outcome(applyErr); {
	case len(refused) > 0:
		var readErr error
		found, readErr = refusing(ctx, tenant, applied, refusal(cp, applied.Type, refused, others, nil), refused)
		syncErr = errors.Join(syncErr, readErr)
	case applyErr == nil && len(others) > 0:
		found = new(standing(applied, refusal(cp, applied.Type, nil, others, nil)))
	case applyErr == nil:
		found = new(newCondition(cp, applied.Type, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, fmt.Sprintf("%d objects are applied and the inventory is pruned", len(objects))))
	case answered || applied.Status != metav1.ConditionTrue && !slices.Contains([]string{lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere}, applied.Reason):
		// Without an answer a True stays, and so do a refused object and another owner's: nothing says that they are gone.
		found = new(newCondition(cp, applied.Type, metav1.ConditionFalse, reason, message))
	}
	var addons lodiav1alpha1.AddonsStatus
	if contains(written, entryOf(v.clusterInfo)) {
		addons.ClusterCATime = clusterCA
	}
	if applyErr == nil && len(refused) == 0 && len(others) == 0 {
		addons.Rendered = lodiav1alpha1.Rendered{Version: v.Version, OperatorRevision: r.Revision}
	}
	if (addons.Version != "" || reported.Version != "") && rendersEndpoint(objects, written, reported.Endpoint, cp.Status.Endpoint) {
		addons.Endpoint = cp.Status.Endpoint
	}
	var rollsOut *metav1.Condition
	switch {
	case read && rolloutErr == nil:
		rollsOut = &rolled
	case available.Reason != lodiav1alpha1.ReasonAvailable && available.Reason != lodiav1alpha1.ReasonRolloutPending:
		// The last rollout that was read stays. Before the first, the condition says what stopped the read.
		stopped := applyErr
		if read {
			stopped = rolloutErr
		}
		reason, message, _ := outcome(stopped)
		rollsOut = new(newCondition(cp, available.Type, metav1.ConditionFalse, reason, message))
	}
	if err := r.applyStatus(ctx, cp, stored, addons, found, rollsOut); err != nil || syncErr != nil {
		return ctrl.Result{}, errors.Join(syncErr, err)
	}
	return ctrl.Result{RequeueAfter: r.ApplyPeriod}, nil
}

// hold is a pass before the running revision is granted (docs/decisions/release-by-grant.md).
// It makes again what is missing, and tries the writes of the grant while something is wrong
// (docs/decisions/held-writes-by-dry-run.md).
// One of these without an answer ends what the pass asks of the tenant, and not what it reports.
// Where the running operator cannot render them, objects is nil.
// refused are the refusals of the tunnel's pair and of cluster-info, which a held tenant gets, too.
func (r *Reconciler) hold(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, tenant tenantAPI, objects []*unstructured.Unstructured, applied, available metav1.Condition, refused []*failure) (ctrl.Result, error) {
	listed, missing, others, inventoried, err := heldInventory(ctx, tenant, objects)
	if err != nil {
		return ctrl.Result{}, err
	}
	var failures, tried []*failure
	var cut error
	for _, obj := range missing {
		// By apply, and not by create, or Lodia would take it for another owner's.
		// The file that its pods read may still be the granted revision's.
		err := tenant.apply(ctx, obj, false)
		if f, ok := errors.AsType[*failure](err); ok && f.reason == lodiav1alpha1.ReasonRefused {
			failures = append(failures, f)
		} else if err != nil {
			cut = err
			break
		}
	}
	whole := cut == nil && inventoried && cp.Status.Addons != nil && cp.Status.Addons.Version != ""
	refusing := slices.Contains(contract.Refusals(), applied.Reason)
	trying := cut == nil && objects != nil && (refusing || applied.Status != metav1.ConditionTrue)
	if trying {
		_, tried, _, cut = applyInventory(ctx, tenant.dryRun(), objects)
		if f, ok := errors.AsType[*failure](cut); ok && f.reason == lodiav1alpha1.ReasonRefused {
			tried, cut = append(tried, f), nil
		}
	}
	refused = append(refused, failures...)
	tried = slices.DeleteFunc(tried, func(f *failure) bool {
		return slices.ContainsFunc(refused, func(met *failure) bool { return met.entry.id() == f.entry.id() })
	})
	var found, rollsOut *metav1.Condition
	switch {
	case len(refused) > 0 || len(others) > 0 || len(tried) > 0:
		met := at(refusal(cp, applied.Type, refused, others, tried), applied.ObservedGeneration)
		if len(failures) == 0 && (applied.Status == metav1.ConditionTrue || whole) {
			met.Status = metav1.ConditionTrue
		}
		found = &met
	// A cut pass that met nothing can say neither that a refusal is gone nor that the tenant accepts everything.
	case cut != nil:
		return ctrl.Result{}, cut
	// Else a wait over a healthy render, as a restart of the API server leaves, would last until the grant, and so would a refusal that no dry run finds.
	case whole && (refusing || applied.Status == metav1.ConditionFalse && strings.HasPrefix(applied.Reason, "WaitingFor")):
		found = new(at(newCondition(cp, applied.Type, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied,
			fmt.Sprintf("the %d objects the inventory lists are applied; this release of Lodia (operator revision %s) has not reached this cluster yet: Progressing says what it waits for", len(listed), r.Revision)), applied.ObservedGeneration))
	case trying && refusing:
		accepted := "the tenant accepts by dry run every write of this release of Lodia (operator revision " + r.Revision + "), which has not reached this cluster yet: Progressing says what it waits for"
		if applied.Status == metav1.ConditionTrue {
			found = new(at(newCondition(cp, applied.Type, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, accepted), applied.ObservedGeneration))
		} else {
			found = new(at(newCondition(cp, applied.Type, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, accepted), applied.ObservedGeneration))
		}
	}
	syncErr := errors.Join(joined(refused), joined(tried), cut)
	if slices.ContainsFunc(listed, isWorkload) {
		// Only a pass without a render has not looked at them all, and that one can have met no refusal to report.
		rolled, err := rollout(ctx, tenant, cp, listed, nil)
		if err != nil {
			return ctrl.Result{}, err
		}
		rollsOut = new(at(rolled, available.ObservedGeneration))
	}
	if err := r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{}, found, rollsOut); err != nil || syncErr != nil {
		return ctrl.Result{}, errors.Join(syncErr, err)
	}
	return ctrl.Result{RequeueAfter: r.ApplyPeriod}, nil
}

func at(c metav1.Condition, generation int64) metav1.Condition {
	c.ObservedGeneration = generation
	return c
}

// standing is for a refusal over objects that exist, which takes no availability away
// (docs/decisions/conditions-report-availability.md).
func standing(previous, refused metav1.Condition) metav1.Condition {
	if previous.Status == metav1.ConditionTrue {
		refused.Status = metav1.ConditionTrue
		return at(refused, previous.ObservedGeneration)
	}
	return refused
}

// refusing looks whether the objects refused exist: a refused creation leaves none, and then refused is the whole condition.
// It returns none where the tenant does not answer.
func refusing(ctx context.Context, a tenantAPI, previous, refused metav1.Condition, failures []*failure) (*metav1.Condition, error) {
	for _, f := range failures {
		existing, err := a.look(ctx, f.entry, nil)
		switch _, _, answered := outcome(err); {
		case err != nil && !answered:
			return nil, err
		case existing == nil:
			return &refused, err
		}
	}
	return new(standing(previous, refused)), nil
}

// The tenant's administrator can write an inventory that brings maxEntries refused prunes, which would pass the bound of a message.
const (
	maxRefused = 3
	maxForeign = 10
)

// refusal takes failures and others, which the pass met itself, and tried, the writes that a dry run found refused.
func refusal(cp *lodiav1alpha1.ControlPlane, conditionType string, failures []*failure, others []foreignObject, tried []*failure) metav1.Condition {
	var parts []string
	if len(failures) > 0 {
		named := make([]string, 0, maxRefused+1)
		for _, f := range failures[:min(len(failures), maxRefused)] {
			named = append(named, f.entry.String()+" "+f.verdict)
		}
		if more := len(failures) - maxRefused; more > 0 {
			named = append(named, fmt.Sprintf("%d more objects are refused", more))
		}
		parts = append(parts, named...)
	}
	if len(others) > 0 {
		var ofAddons, ofNone []string
		for _, o := range others[:min(len(others), maxForeign)] {
			named := o.String() + " exists and is not Lodia's: " + o.owners()
			if slices.Contains(goingWithAddons, o.Name) {
				ofAddons = append(ofAddons, named)
			} else {
				ofNone = append(ofNone, named)
			}
		}
		parts = append(parts, ordering(ofAddons, "delete it or disable the addon", "delete them or disable their addons")...)
		parts = append(parts, ordering(ofNone, "delete it", "delete them")...)
		if more := len(others) - maxForeign; more > 0 {
			parts = append(parts, fmt.Sprintf("%d more objects are another owner's", more))
		}
	}
	if len(tried) > 0 {
		named := make([]string, 0, maxRefused+1)
		for _, f := range tried[:min(len(tried), maxRefused)] {
			named = append(named, "a dry run shows that the tenant would refuse the next write of "+f.entry.String()+": "+apistatus.Why(f.err))
		}
		if more := len(tried) - maxRefused; more > 0 {
			named = append(named, fmt.Sprintf("%d more writes would be refused", more))
		}
		parts = append(parts, named...)
	}
	reason := lodiav1alpha1.ReasonRefused
	// What the pass met itself gives the reason before what a dry run found.
	if len(failures) == 0 && len(others) > 0 {
		reason = lodiav1alpha1.ReasonObjectsControlledElsewhere
	}
	return newCondition(cp, conditionType, metav1.ConditionFalse, reason, strings.Join(parts, "; "))
}

func ordering(named []string, one, many string) []string {
	switch len(named) {
	case 0:
		return nil
	case 1:
		return append(named, one)
	}
	return append(named, many)
}

func joined(failures []*failure) error {
	errs := make([]error, 0, len(failures))
	for _, f := range failures {
		errs = append(errs, f)
	}
	return errors.Join(errs...)
}

// outcome also says whether the tenant answered.
func outcome(err error) (reason, message string, answered bool) {
	if f, ok := errors.AsType[*failure](err); ok && f.verdict != "" {
		return f.reason, f.entry.String() + " " + f.verdict, true
	}
	if err != nil {
		message = "the last request to the tenant's API server failed: " + apistatus.Failure(err)
	}
	return lodiav1alpha1.ReasonApplying, message, false
}

// wait is the addons'. It writes access with them, where that waits, too.
func (r *Reconciler) wait(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, reason, message string, access *metav1.Condition) error {
	return r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{}, access,
		waiting(cp, lodiav1alpha1.ConditionAddonsApplied, reason, message),
		waiting(cp, lodiav1alpha1.ConditionAddonsAvailable, reason, message))
}

// waiting is nil over a condition that describes an earlier generation.
// Tenant has not acted on this one, and a held pass writes True over a wait, at the generation that the wait names.
// It is nil, too, over an AddonsApplied that reports a refusal or an unfinished apply, since a lost access undoes neither.
func waiting(cp *lodiav1alpha1.ControlPlane, conditionType, reason, message string) *metav1.Condition {
	c := previous(cp, conditionType)
	if c.ObservedGeneration < cp.Generation || conditionType == lodiav1alpha1.ConditionAddonsApplied && slices.Contains([]string{lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonApplying}, c.Reason) {
		return nil
	}
	return new(newCondition(cp, conditionType, metav1.ConditionFalse, reason, message))
}

type secretRead struct {
	secret lodiav1alpha1.Secret
	obj    *corev1.Secret
}

// In place of the credentials the string says why a Secret cannot be used.
func (r *Reconciler) credentials(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*corev1.Secret, []byte, *corev1.Secret, string, error) {
	bundle, kubeconfig, tunnelClient := &corev1.Secret{}, &corev1.Secret{}, &corev1.Secret{}
	reads := []secretRead{{lodiav1alpha1.CABundleSecret, bundle}, {lodiav1alpha1.LodiaKubeconfigSecret, kubeconfig}}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		reads = append(reads, secretRead{lodiav1alpha1.TunnelClientSecret, tunnelClient})
	}
	unusable, err := r.readSecrets(ctx, cp, reads)
	if err != nil || unusable != "" {
		return nil, nil, nil, unusable, err
	}
	return bundle, kubeconfig.Data[lodiav1alpha1.KubeconfigKey], tunnelClient, "", nil
}

// readSecrets stops at the first Secret that cannot be used, and returns why.
func (r *Reconciler) readSecrets(ctx context.Context, cp *lodiav1alpha1.ControlPlane, reads []secretRead) (string, error) {
	for _, read := range reads {
		obj, name := read.obj, read.secret.Name(cp.Name)
		key := client.ObjectKey{Namespace: cp.Namespace, Name: name}
		err := r.Secrets.Get(ctx, key, obj)
		if err == nil && keptApart(obj, cp) != "" {
			// A wait is never decided on a copy, which may be out of date.
			*obj = corev1.Secret{}
			err = r.Reader.Get(ctx, key, obj)
		}
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("Secret %s does not exist", name), nil
		}
		if err != nil {
			return "", err
		}
		if message := keptApart(obj, cp); message != "" {
			return message, nil
		}
	}
	return "", nil
}

func keptApart(obj *corev1.Secret, cp *lodiav1alpha1.ControlPlane) string {
	if ref := ownership.ControlledElsewhere(obj, cp); ref != nil {
		return ownership.ControlledBy("Secret "+obj.Name, ref)
	}
	// It is not the builder's until the builder has adopted it, and a restored ControlPlane adopts none.
	if !metav1.IsControlledBy(obj, cp) {
		return fmt.Sprintf("Secret %s is not controlled by this ControlPlane", obj.Name)
	}
	return ""
}

// deliverTunnelClient brings a renewed pair to the tenant before any condition is read, since none proves that the API server cannot take it.
// An expired pair takes the API away from every pod.
// It reports the pair that the nodes have from then on.
// The failure is a refusal for hold to report, since a granted pass meets it again with its own apply.
func (r *Reconciler) deliverTunnelClient(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane) (*failure, error) {
	kubeconfig, pair := &corev1.Secret{}, &corev1.Secret{}
	unusable, err := r.readSecrets(ctx, cp, []secretRead{{lodiav1alpha1.LodiaKubeconfigSecret, kubeconfig}, {lodiav1alpha1.TunnelClientSecret, pair}})
	if unusable != "" {
		return nil, nil
	}
	key := client.ObjectKeyFromObject(cp)
	var held, stood bool
	if err == nil {
		held, stood, err = r.applyTunnelClient(ctx, key, kubeconfig.Data[lodiav1alpha1.KubeconfigKey], pair)
	}
	log, now := r.logs.Of(key), r.Clock.Now()
	if meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady) {
		log.Error(ctx, now, "could not deliver the tunnel's client certificate", err)
	} else {
		log.Info(ctx, now, "the tunnel's client certificate is not delivered yet", err)
	}
	if f, ok := errors.AsType[*failure](err); ok && f.verdict != "" {
		return f, nil
	}
	hash := contract.TunnelClientHash(pair.Data)
	if !held || stood && cp.Status.Addons != nil && cp.Status.Addons.TunnelClient.Hash == hash {
		return nil, nil
	}
	return nil, r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{TunnelClient: lodiav1alpha1.TunnelClientStatus{Hash: hash, Since: metav1.NewTime(now)}})
}

// applyTunnelClient says whether the tenant's Secret holds pair, and whether it held it before.
func (r *Reconciler) applyTunnelClient(ctx context.Context, key types.NamespacedName, kubeconfig []byte, pair *corev1.Secret) (held, stood bool, err error) {
	tenant, err := r.reach(key, kubeconfig)
	if err != nil {
		return false, false, err
	}
	secret := apiserverProxyClient(pair.Data[corev1.TLSCertKey], pair.Data[corev1.TLSPrivateKeyKey])
	existing, err := tenant.look(ctx, entryOf(secret), secret.Object)
	// A first write has to come after the inventory's, and another owner's Secret stays.
	if err != nil || existing == nil || !existing.applied {
		return false, false, err
	}
	err = tenant.apply(ctx, secret, true)
	return err == nil, existing.stands, err
}

func (r *Reconciler) reach(key types.NamespacedName, kubeconfig []byte) (tenantAPI, error) {
	r.mu.Lock()
	if r.clients == nil {
		r.clients, r.records = tenantclient.NewClients(r.options()), map[types.NamespacedName]*record{}
	}
	if r.records[key] == nil {
		r.records[key] = &record{}
	}
	clients, kept := r.clients, r.records[key]
	r.mu.Unlock()
	c, err := clients.Of(key, kubeconfig)
	return tenantAPI{client: c, seen: map[entry]*object{}, kept: kept}, err
}

func (r *Reconciler) options() tenantclient.Options {
	return tenantclient.Options{Connections: 1, Timeout: readTimeout, Dial: r.Dial}
}

func (r *Reconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs.Forget(key)
	if r.clients != nil {
		r.clients.Forget(key)
		delete(r.records, key)
	}
}

func isWorkload(e entry) bool {
	return e.Group == "apps" && (e.Kind == "DaemonSet" || e.Kind == "Deployment")
}

func rollout(ctx context.Context, a tenantAPI, cp *lodiav1alpha1.ControlPlane, entries []entry, others []foreignObject) (metav1.Condition, error) {
	var names, pending []string
	for _, e := range entries {
		if !isWorkload(e) || isForeign(others, e) {
			continue
		}
		names = append(names, e.Name)
		workload, err := a.look(ctx, e, nil)
		if err != nil {
			return metav1.Condition{}, err
		}
		if workload == nil {
			// A held pass does not make again one that this release does not render.
			pending = append(pending, e.Name+" is missing")
		} else if want, available, done := rolledOut(e.Kind, workload); !done {
			pending = append(pending, fmt.Sprintf("%s %d of %d available", e.Name, available, want))
		}
	}
	if len(pending) > 0 {
		slices.Sort(pending)
		return newCondition(cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending, strings.Join(pending, ", ")), nil
	}
	slices.Sort(names)
	return newCondition(cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, "rolled out: "+strings.Join(names, ", ")), nil
}

func rolledOut(kind string, w *object) (int32, int32, bool) {
	if kind == "DaemonSet" {
		return w.desiredNumberScheduled, w.available, w.observedGeneration >= w.generation && w.updated == w.desiredNumberScheduled && w.available == w.desiredNumberScheduled
	}
	want := int32(1)
	if w.replicas != nil {
		want = *w.replicas
	}
	return want, w.available, w.observedGeneration >= w.generation && w.updated == want && w.available == want
}

func previous(cp *lodiav1alpha1.ControlPlane, conditionType string) metav1.Condition {
	if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); c != nil {
		return *c
	}
	return statuswrite.FirstPass(cp, conditionType)
}

func newCondition(cp *lodiav1alpha1.ControlPlane, conditionType string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: conditionType, Status: status, Reason: reason, Message: message, ObservedGeneration: cp.Generation}
}

// applyStatus writes what the pass found, and has it go on from there: no condition that is nil, and of the addons no field that is empty.
// A condition that no pass has looked at yet says so.
func (r *Reconciler) applyStatus(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, addons lodiav1alpha1.AddonsStatus, found ...*metav1.Condition) error {
	w := statuswrite.Writer{Client: r.Client, Manager: FieldManager, Events: r.Events}
	written, err := statuswrite.Write(ctx, w, stored, func(next *lodiav1alpha1.ControlPlane) {
		for _, conditionType := range owned {
			if meta.FindStatusCondition(next.Status.Conditions, conditionType) == nil {
				meta.SetStatusCondition(&next.Status.Conditions, statuswrite.FirstPass(cp, conditionType))
			}
		}
		for _, c := range found {
			if c != nil {
				meta.SetStatusCondition(&next.Status.Conditions, *c)
			}
		}
		if addons == (lodiav1alpha1.AddonsStatus{}) {
			return
		}
		next.Status.Addons = cmp.Or(next.Status.Addons, &lodiav1alpha1.AddonsStatus{})
		if addons.Version != "" {
			next.Status.Addons.Rendered = addons.Rendered
		}
		if addons.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
			next.Status.Addons.Endpoint = addons.Endpoint
		}
		if addons.TrustTime != nil {
			next.Status.Addons.TrustTime = addons.TrustTime
		}
		if addons.ClusterCATime != nil {
			next.Status.Addons.ClusterCATime = addons.ClusterCATime
		}
		if addons.TunnelClient != (lodiav1alpha1.TunnelClientStatus{}) {
			next.Status.Addons.TunnelClient = addons.TunnelClient
		}
	})
	if err != nil {
		return err
	}
	*stored, *cp = *written, *tenantReads(written)
	return nil
}
