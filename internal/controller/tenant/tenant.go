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
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/tenantclient"
	"go.lodia.io/lodia/internal/wake"
)

const (
	Name         = "tenant"
	FieldManager = "lodia/" + Name
)

// waitPeriod is for what no event reports: the addons' pods on the nodes, a ConfigMap that kube-apiserver writes again, and a Secret that is missing or not this ControlPlane's.
const waitPeriod = time.Minute

// A pass sends its requests one after another, and has a minute for all of them
// (docs/decisions/one-client-for-a-tenant.md).
const (
	// deliveryTimeout also bounds the dial and the handshake of every request, so that a tenant that drops packets does not hold a dial for applyTimeout.
	deliveryTimeout = 10 * time.Second
	applyTimeout    = 30 * time.Second
)

// noAccess is the addons' wait for the access, whatever AccessReady says of it.
const noAccess = "AccessReady is not True for this generation"

// owned are the conditions that Tenant writes.
var owned = []string{lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable}

type Reconciler struct {
	client.Client
	// Reader reads past the cache.
	Reader client.Reader
	// Secrets reads copies (internal/secretcache), since the cache drops the data.
	Secrets     client.Reader
	Events      events.EventRecorder
	Clock       clock.PassiveClock
	ApplyPeriod time.Duration
	// SignerPropagation is how long a change of the client CA bundle may take to reach every API server, as for PKI.
	SignerPropagation time.Duration
	ExecImage         string
	// Revision is the running operator's.
	Revision string
	// Dial is for tests: envtest has no DNS for the tenant's Service.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)

	mu      sync.Mutex
	clients *tenantclient.Clients
	written consistency.Writes
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	return ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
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
		version := func(component lodiav1alpha1.ComponentStatus) lodiav1alpha1.ComponentStatus {
			return lodiav1alpha1.ComponentStatus{Rendered: lodiav1alpha1.Rendered{Version: component.Version}}
		}
		c.Status.Components = &lodiav1alpha1.ComponentsStatus{
			APIServer:         lodiav1alpha1.APIServerStatus{ComponentStatus: version(components.APIServer.ComponentStatus), ClientTrustReductionTime: components.APIServer.ClientTrustReductionTime.DeepCopy()},
			ControllerManager: version(components.ControllerManager),
			Scheduler:         version(components.Scheduler),
		}
		// It only wakes: a member restored from an old snapshot has lost what Tenant wrote last, and may have brought an old client-ca-file back.
		c.Status.Components.APIServer.MemberRestoreDetectionTime = components.APIServer.MemberRestoreDetectionTime.DeepCopy()
	}
	c.Status.Endpoint = cp.Status.Endpoint
	if addons := cp.Status.Addons; addons != nil {
		c.Status.Addons = &lodiav1alpha1.AddonsStatus{Rendered: lodiav1alpha1.Rendered{Version: addons.Version}, Endpoint: addons.Endpoint}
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
	// Of its own conditions a pass acts by the status of AccessReady and the status and reason of AddonsApplied alone.
	// The rest decides what it reports, and when it looks again.
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{
		lodiav1alpha1.ConditionAPIServerReady: wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionAccessReady:    wake.Status,
		lodiav1alpha1.ConditionAddonsApplied:  wake.Status | wake.Reason,
	})
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, stored); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.NamespacedName)
			r.written.Forget(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := tenantReads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		return ctrl.Result{}, nil
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		r.deliverTunnelClient(ctx, cp)
	}
	usable, err := r.written.Usable(ctx, r.Reader, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !usable {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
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
	clusterCA, kubeconfig, tunnelClient, unusable, err := r.credentials(ctx, cp)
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
		return ctrl.Result{RequeueAfter: min(waitPeriod, r.ApplyPeriod)}, nil
	}
	trust, err := r.clientTrust(ctx, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	tenant, err := r.reach(client.ObjectKeyFromObject(cp), kubeconfig, applyTimeout)
	if err != nil {
		return ctrl.Result{}, err
	}
	access, look, refused, unanswered := r.access(ctx, cp, tenant, kubeconfig, trust)
	// Before the addons, since Health and the components' credentials wait for AccessReady, and a rotation for the stamp.
	err = r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{ClientTrustReductionTime: look.stamp}, access)
	// The addons are not Applying where the access got no answer, since that says that an apply of theirs has stopped half-way.
	// Lifecycle ends it with a release at once, outside the window and without a slot.
	switch {
	case err != nil:
	case !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionAccessReady):
		err = r.wait(ctx, cp, stored, lodiav1alpha1.ReasonWaitingForAccess, noAccess, nil)
	case unanswered == nil:
		result, err = r.addons(ctx, cp, stored, tenant, clusterCA, tunnelClient)
	}
	if err := errors.Join(joined(refused), unanswered, err); err != nil {
		return ctrl.Result{}, err
	}
	if look.after > 0 && (result.RequeueAfter == 0 || look.after < result.RequeueAfter) {
		result.RequeueAfter = look.after
	}
	return result, nil
}

func (r *Reconciler) addons(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, tenant tenantAPI, clusterCA []byte, tunnelClient *corev1.Secret) (ctrl.Result, error) {
	applied, available := previous(cp, lodiav1alpha1.ConditionAddonsApplied), previous(cp, lodiav1alpha1.ConditionAddonsAvailable)
	if reason, message := waitsFor(cp); message != "" {
		return ctrl.Result{}, r.wait(ctx, cp, stored, reason, message, nil)
	}
	held := cp.Status.Target.OperatorRevision != r.Revision
	v, outside, err := newValues(cp, clusterCA)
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
		return r.hold(ctx, cp, stored, tenant, objects, applied, available)
	}

	others, refused, written, applyErr := applyInventory(ctx, tenant, objects)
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
	reported := ptr.Deref(cp.Status.Addons, lodiav1alpha1.AddonsStatus{})
	var addons lodiav1alpha1.AddonsStatus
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
	return r.next(previous(cp, available.Type)), nil
}

// hold is a pass before Lifecycle grants the running revision (docs/decisions/release-by-grant.md).
// It makes again what is missing, and tries the writes of the grant while something is wrong
// (docs/decisions/held-writes-by-dry-run.md).
// objects is nil where the running operator cannot render them.
func (r *Reconciler) hold(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, tenant tenantAPI, objects []*unstructured.Unstructured, applied, available metav1.Condition) (ctrl.Result, error) {
	listed, missing, others, inventoried, err := heldInventory(ctx, tenant, objects)
	if err != nil {
		return ctrl.Result{}, err
	}
	var failures []*failure
	for _, obj := range missing {
		// By apply, and not by create, or Lodia would take it for another owner's.
		err := apply(ctx, tenant, obj)
		if f, ok := errors.AsType[*failure](err); ok && f.reason == lodiav1alpha1.ReasonRefused {
			failures = append(failures, f)
		} else if err != nil {
			return ctrl.Result{}, errors.Join(joined(failures), err)
		}
	}
	refusing := slices.Contains(contract.Refusals(), applied.Reason)
	trying := objects != nil && (refusing || applied.Status != metav1.ConditionTrue)
	var tried []*failure
	if trying {
		_, refused, _, err := applyInventory(ctx, tenant.dryRun(), objects)
		if f, ok := errors.AsType[*failure](err); ok && f.reason == lodiav1alpha1.ReasonRefused {
			refused, err = append(refused, f), nil
		}
		if err != nil {
			return ctrl.Result{}, errors.Join(joined(failures), err)
		}
		tried = refused
	}
	whole := inventoried && cp.Status.Addons != nil && cp.Status.Addons.Version != ""
	var found, rollsOut *metav1.Condition
	switch {
	case len(failures) > 0 || len(others) > 0 || len(tried) > 0:
		met := at(refusal(cp, applied.Type, failures, others, tried), applied.ObservedGeneration)
		if len(failures) == 0 && (applied.Status == metav1.ConditionTrue || whole) {
			met.Status = metav1.ConditionTrue
		}
		found = &met
	// Else a wait over a healthy render, as a restart of the API server leaves, would last until the grant, and so would a refusal that no dry run finds.
	case whole && (refusing || applied.Status == metav1.ConditionFalse && strings.HasPrefix(applied.Reason, "WaitingFor")):
		found = new(at(newCondition(cp, applied.Type, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied,
			fmt.Sprintf("the %d objects the inventory lists are applied; waiting for Lifecycle to grant the running operator revision %s", len(listed), r.Revision)), applied.ObservedGeneration))
	case trying && refusing:
		accepted := "the tenant accepts by dry run every write of the running operator revision " + r.Revision + "; waiting for Lifecycle to grant it"
		if applied.Status == metav1.ConditionTrue {
			found = new(at(newCondition(cp, applied.Type, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, accepted), applied.ObservedGeneration))
		} else {
			found = new(at(newCondition(cp, applied.Type, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, accepted), applied.ObservedGeneration))
		}
	}
	refused := errors.Join(joined(failures), joined(tried))
	if slices.ContainsFunc(listed, isWorkload) {
		rolled, err := rollout(ctx, tenant, cp, listed, nil)
		switch {
		case err == nil:
			rollsOut = new(at(rolled, available.ObservedGeneration))
		case refused == nil:
			return ctrl.Result{}, err
		}
		refused = errors.Join(refused, err)
	}
	if err := r.applyStatus(ctx, cp, stored, lodiav1alpha1.AddonsStatus{}, found, rollsOut); err != nil || refused != nil {
		return ctrl.Result{}, errors.Join(refused, err)
	}
	return r.next(previous(cp, available.Type)), nil
}

func (r *Reconciler) next(available metav1.Condition) ctrl.Result {
	if available.Status != metav1.ConditionTrue {
		return ctrl.Result{RequeueAfter: min(waitPeriod, r.ApplyPeriod)}
	}
	return ctrl.Result{RequeueAfter: r.ApplyPeriod}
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
		existing, err := readEntry(ctx, a, f.entry)
		switch _, _, answered := outcome(err); {
		case err != nil && !answered:
			return nil, err
		case existing == nil:
			return &refused, err
		}
	}
	return new(standing(previous, refused)), nil
}

// maxRefused bounds what a message names of each kind.
// The tenant's administrator can write an inventory that brings maxEntries refused prunes, which would pass the bound of a message.
const maxRefused = 10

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
		parts = append(parts, strings.Join(named, "; ")+"; the reason is in Lodia's log")
	}
	if len(others) > 0 {
		named := make([]string, 0, maxRefused+1)
		for _, o := range others[:min(len(others), maxRefused)] {
			named = append(named, o.String()+" exists and is not Lodia's: "+o.owners())
		}
		ending := "; delete it or disable the addon"
		if len(others) > 1 {
			ending = "; delete them or disable their addons"
		}
		if more := len(others) - maxRefused; more > 0 {
			named = append(named, fmt.Sprintf("%d more objects are another owner's", more))
		}
		parts = append(parts, strings.Join(named, "; ")+ending)
	}
	if len(tried) > 0 {
		named := make([]string, 0, maxRefused+1)
		for _, f := range tried[:min(len(tried), maxRefused)] {
			named = append(named, "the grant's write of "+f.entry.String()+" would be refused: the dry run "+f.verdict)
		}
		if more := len(tried) - maxRefused; more > 0 {
			named = append(named, fmt.Sprintf("%d more writes of the grant would be refused", more))
		}
		parts = append(parts, strings.Join(named, "; ")+"; the reason is in Lodia's log")
	}
	reason := lodiav1alpha1.ReasonRefused
	// What the pass met itself gives the reason before what a dry run found.
	if len(failures) == 0 && len(others) > 0 {
		reason = lodiav1alpha1.ReasonObjectsControlledElsewhere
	}
	return newCondition(cp, conditionType, metav1.ConditionFalse, reason, strings.Join(parts, "; "))
}

func joined(failures []*failure) error {
	errs := make([]error, 0, len(failures))
	for _, f := range failures {
		errs = append(errs, f)
	}
	return errors.Join(errs...)
}

// outcome also says whether the tenant answered.
func outcome(err error) (string, string, bool) {
	if f, ok := errors.AsType[*failure](err); ok && f.verdict != "" {
		return f.reason, f.entry.String() + " " + f.verdict + "; the reason is in Lodia's log", true
	}
	return lodiav1alpha1.ReasonApplying, "the tenant's API server does not answer; the error is in Lodia's log", false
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
func (r *Reconciler) credentials(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]byte, []byte, *corev1.Secret, string, error) {
	bundle, kubeconfig, tunnelClient := &corev1.Secret{}, &corev1.Secret{}, &corev1.Secret{}
	reads := []secretRead{{lodiav1alpha1.CABundleSecret, bundle}, {lodiav1alpha1.LodiaKubeconfigSecret, kubeconfig}}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		reads = append(reads, secretRead{lodiav1alpha1.TunnelClientSecret, tunnelClient})
	}
	unusable, err := r.readSecrets(ctx, cp, reads)
	if err != nil || unusable != "" {
		return nil, nil, nil, unusable, err
	}
	return bundle.Data[lodiav1alpha1.CACertKey], kubeconfig.Data[lodiav1alpha1.KubeconfigKey], tunnelClient, "", nil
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
		return fmt.Sprintf("Secret %s is kept by %s %s with UID %s", obj.Name, ref.Kind, ref.Name, ref.UID)
	}
	// It is not PKI's until PKI has adopted it, and a restored ControlPlane adopts none.
	if !metav1.IsControlledBy(obj, cp) {
		return fmt.Sprintf("Secret %s is not controlled by this ControlPlane", obj.Name)
	}
	return ""
}

// deliverTunnelClient brings a renewed pair to the tenant before any condition is read, since none proves that the API server cannot take it.
// An expired pair takes the API away from every pod.
func (r *Reconciler) deliverTunnelClient(ctx context.Context, cp *lodiav1alpha1.ControlPlane) {
	kubeconfig, pair := &corev1.Secret{}, &corev1.Secret{}
	unusable, err := r.readSecrets(ctx, cp, []secretRead{{lodiav1alpha1.LodiaKubeconfigSecret, kubeconfig}, {lodiav1alpha1.TunnelClientSecret, pair}})
	if unusable != "" {
		return
	}
	if err == nil {
		err = r.applyTunnelClient(ctx, client.ObjectKeyFromObject(cp), kubeconfig.Data[lodiav1alpha1.KubeconfigKey], pair)
	}
	if err != nil {
		logf.FromContext(ctx).Error(err, "deliver the tunnel's client certificate")
	}
}

func (r *Reconciler) applyTunnelClient(ctx context.Context, key types.NamespacedName, kubeconfig []byte, pair *corev1.Secret) error {
	tenant, err := r.reach(key, kubeconfig, deliveryTimeout)
	if err != nil {
		return err
	}
	e := entry{Version: "v1", Kind: "Secret", Namespace: metav1.NamespaceSystem, Name: apiserverProxyClientSecret}
	existing, err := tenant.readObject(ctx, e)
	// A first write has to come after the inventory's, and another owner's Secret stays.
	if err != nil || existing == nil || !existing.applied {
		return err
	}
	body, err := apiserverProxyClient(pair.Data[corev1.TLSCertKey], pair.Data[corev1.TLSPrivateKeyKey]).MarshalJSON()
	if err != nil {
		return err
	}
	return tenant.apply(ctx, e, body)
}

func (r *Reconciler) reach(key types.NamespacedName, kubeconfig []byte, timeout time.Duration) (tenantAPI, error) {
	r.mu.Lock()
	if r.clients == nil {
		r.clients = tenantclient.NewClients(r.options())
	}
	clients := r.clients
	r.mu.Unlock()
	c, err := clients.Of(key, kubeconfig)
	return tenantAPI{client: c, timeout: timeout}, err
}

func (r *Reconciler) options() tenantclient.Options {
	return tenantclient.Options{Connections: 1, Timeout: deliveryTimeout, Dial: r.Dial}
}

func (r *Reconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.clients != nil {
		r.clients.Forget(key)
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
		body, err := a.read(ctx, e)
		if err == nil && body != nil {
			var w *workload
			if w, err = tenantclient.Decode(body, nil, workloadOf(e.Kind)); err == nil {
				if want, available, done := rolledOut(e.Kind, w); !done {
					pending = append(pending, fmt.Sprintf("%s %d of %d available", e.Name, available, want))
				}
			}
		}
		switch {
		case err != nil:
			return metav1.Condition{}, failed(e, err)
		case body == nil:
			// A held pass does not make again one that this release does not render.
			pending = append(pending, e.Name+" is missing")
		}
	}
	if len(pending) > 0 {
		slices.Sort(pending)
		return newCondition(cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonRolloutPending, strings.Join(pending, ", ")), nil
	}
	slices.Sort(names)
	return newCondition(cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, strings.Join(names, ", ")+" are rolled out"), nil
}

func rolledOut(kind string, w *workload) (int32, int32, bool) {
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
	w := statuswrite.Writer{Client: r.Client, Reader: r.Reader, Manager: FieldManager, Events: r.Events, Writes: &r.written}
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
		if addons.ClientTrustReductionTime != nil {
			next.Status.Addons.ClientTrustReductionTime = addons.ClientTrustReductionTime
		}
	})
	if err != nil {
		return err
	}
	*stored, *cp = *written, *tenantReads(written)
	return nil
}
