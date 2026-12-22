// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package workloads is the Workloads controller.
package workloads

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/envoygateway"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/versions"
	"go.lodia.io/lodia/internal/wake"
)

const (
	Name         = "workloads"
	FieldManager = "lodia/" + Name

	// timedOutReason is the Deployment controller's reason for a rollout past its progress deadline
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/deployment/util/deployment_util.go#L85-L86).
	timedOutReason = "ProgressDeadlineExceeded"

	// The MaxLength of version and operatorRevision in status.components.
	maxVersion  = 16
	maxRevision = 128

	// componentPods is more than a template can have: five replicas, and five that a scale-down still deletes.
	componentPods = 16
	exitsAgain    = 15 * time.Second
	exitsAtMost   = 5 * time.Minute

	// exitedOnError is the reason that a container runtime gives an exit with an error, but not one at the memory limit
	// (https://github.com/containerd/containerd/blob/v2.4.2/internal/cri/server/helpers.go#L52-L59).
	exitedOnError = "Error"
)

var (
	releaseTag = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
	// fatalLine is klog's at level F (https://github.com/kubernetes/klog/blob/v2.140.0/internal/buffer/buffer.go#L132-L153).
	fatalLine = regexp.MustCompile(`^F[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6} +[0-9]+ [^ ]+:[0-9]+\] `)
	// goFatal is how Go's runtime begins a panic or a fatal error
	// (https://github.com/golang/go/blob/go1.27.4/src/runtime/panic.go#L734-L755, https://github.com/golang/go/blob/go1.27.4/src/runtime/panic.go#L1236-L1270).
	goFatal = regexp.MustCompile(`^(panic|fatal error): `)
)

// Messages are built from the state alone, never from an error, so a pass that changes nothing writes nothing.
type Reconciler struct {
	client.Client
	// Reader reads past the cache, which holds of most kinds only what carries Lodia's label.
	Reader      client.Reader
	Events      events.EventRecorder
	SignerImage string
	ExecImage   string
	// GatewayAPI and BackendTrafficPolicy say whether the management cluster served these kinds when the operator started.
	GatewayAPI           bool
	BackendTrafficPolicy bool
	// Revision is the running operator's.
	// Workloads renders with it once Lifecycle grants it (docs/decisions/release-by-grant.md).
	Revision           string
	Network            egress.Network
	Resources          map[string]lodiav1alpha1.Resources
	DiscoveryURL       string
	DiscoveryNamespace string
	// Secrets gives the data of a Secret, which the cache leaves out.
	Secrets client.Reader

	writes   sync.Mutex
	gateways map[types.NamespacedName]*fence.Fence

	validating  sync.Mutex
	validations map[types.NamespacedName][]validation

	replacing    sync.Mutex
	replaceAfter map[types.NamespacedName]time.Time

	written consistency.Writes
}

type validation struct {
	key string
	err error
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + Name)
	watched := predicate.NewPredicateFuncs(r.watches)
	b := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(workloadsWatch)).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}, builder.OnlyMetadata).
		Owns(&networkingv1.NetworkPolicy{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(controlPlaneOf), builder.WithPredicates(watched)).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(r.replacements), builder.WithPredicates(replaced))
	if r.DiscoveryURL != "" {
		changed := builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})
		b = b.WatchesMetadata(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.documentsOf)).
			Watches(&admissionregistrationv1.ValidatingAdmissionPolicy{}, mappedOnce(r.publishing), changed).
			Watches(&admissionregistrationv1.ValidatingAdmissionPolicyBinding{}, mappedOnce(r.publishing), changed)
	}
	if r.GatewayAPI {
		if err := mgr.GetFieldIndexer().IndexField(context.Background(), &gatewayv1.TLSRoute{}, hostnamesIndex, routeHostnames); err != nil {
			return err
		}
		b = b.Owns(&gatewayv1.TLSRoute{}).
			Watches(&gatewayv1.TLSRoute{}, handler.EnqueueRequestsFromMapFunc(r.holders)).
			Watches(&gatewayv1.Gateway{}, handler.EnqueueRequestsFromMapFunc(r.parented), builder.WithPredicates(listenersChanged)).
			Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(r.sharers), builder.WithPredicates(createdOrDeleted))
	}
	if r.BackendTrafficPolicy {
		b = b.Owns(&envoygateway.BackendTrafficPolicy{})
	}
	return b.Complete(r)
}

var workloadsWatch = wake.On(workloadsReads, workloadsWakes)

func workloadsReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	if target := cp.Status.Target; target != nil {
		c.Status.Target = &lodiav1alpha1.Target{Version: target.Version, OperatorRevision: target.OperatorRevision}
	}
	c.Status.Datastore.EtcdServers = slices.Clone(cp.Status.Datastore.EtcdServers)
	c.Status.MemberRestore = *cp.Status.MemberRestore.DeepCopy()
	c.Status.Restore = cp.Status.Restore
	c.Status.Components = cp.Status.Components.DeepCopy()
	c.Status.Endpoint = cp.Status.Endpoint
	c.Status.ServiceAccount = *cp.Status.ServiceAccount.DeepCopy()
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{
		lodiav1alpha1.ConditionCertificatesReady:     wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionDatastoreReady:        wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionAddonsApplied:         wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionControllerManagerHeld: wake.Status,
		lodiav1alpha1.ConditionAPIServerReady:        wake.Whole,
		lodiav1alpha1.ConditionRoutesReady:           wake.Whole,
		lodiav1alpha1.ConditionLoadBalancerReady:     wake.Whole,
	})
	return c
}

func workloadsWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	// Of its own reports a pass decides by these alone (imagesOf, rollsFor, trustReduction), and writes back the rest (applyStatus).
	var api lodiav1alpha1.APIServerStatus
	if components := c.Status.Components; components != nil {
		api.Version, api.MemberRestoreDetectionTime = components.APIServer.Version, components.APIServer.MemberRestoreDetectionTime
		api.ClientTrustReductionTime = components.APIServer.ClientTrustReductionTime
	}
	c.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: api}
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{
		lodiav1alpha1.ConditionCertificatesReady:     wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionDatastoreReady:        wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionAddonsApplied:         wake.Status | wake.ObservedGeneration,
		lodiav1alpha1.ConditionControllerManagerHeld: wake.Status,
		lodiav1alpha1.ConditionAPIServerReady:        wake.Status | wake.Reason | wake.ObservedGeneration,
		lodiav1alpha1.ConditionRoutesReady:           wake.Status | wake.Reason,
		lodiav1alpha1.ConditionLoadBalancerReady:     wake.Status | wake.Reason,
	})
	return c
}

// replaced lets through what may change the replacements: restore.Source finds the source by UID, also while it is being deleted.
var replaced = predicate.Funcs{
	CreateFunc: func(event.CreateEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool { return e.ObjectOld.GetUID() != e.ObjectNew.GetUID() },
}

// replacements are the ControlPlanes that were restored from source, since its deletion may release them.
func (r *Reconciler) replacements(ctx context.Context, source client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list, client.InNamespace(source.GetNamespace())); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes that may replace a source", "source", source.GetName())
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if list.Items[i].Status.Restore.SourceRef.UID == source.GetUID() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}

func controlPlaneOf(_ context.Context, secret client.Object) []reconcile.Request {
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: secret.GetNamespace(), Name: secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]}}}
}

func (r *Reconciler) watches(secret client.Object) bool {
	cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	return ok && (slices.Contains(restartOnlyNames(cp), secret.GetName()) || secret.GetName() == lodiav1alpha1.ClientCASecret.Name(cp) ||
		r.DiscoveryURL != "" && secret.GetName() == lodiav1alpha1.ServiceAccountKeysSecret.Name(cp))
}

func restartOnlyNames(cp string) []string {
	var names []string
	for _, secrets := range restartOnly {
		for _, s := range secrets {
			names = append(names, s.Name(cp))
		}
	}
	return names
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=list
// +kubebuilder:rbac:groups="",resources=services;configmaps,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=list
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=tlsroutes,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways,verbs=list;watch
// +kubebuilder:rbac:groups=gateway.envoyproxy.io,resources=backendtrafficpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, stored); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		r.validating.Lock()
		delete(r.validations, req.NamespacedName)
		r.validating.Unlock()
		r.written.Forget(req.NamespacedName)
		return ctrl.Result{}, r.unpublish(ctx, req.NamespacedName)
	}
	cp := workloadsReads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		return ctrl.Result{}, nil
	}
	usable, err := r.written.Usable(ctx, r.Reader, cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !usable {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	if meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady) == nil {
		first := statuswrite.FirstPass(cp, lodiav1alpha1.ConditionAPIServerReady)
		var routes *metav1.Condition
		if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
			routes = as(lodiav1alpha1.ConditionRoutesReady, first)
		}
		if err := r.applyStatus(ctx, cp, stored, published(cp), cp.Status.Components, cp.Status.ServiceAccount, first, routes, balancerOf(cp, first)); err != nil {
			return ctrl.Result{}, err
		}
	}
	now := time.Now()
	in, err := r.readIssuers(ctx, cp, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	pub, pubErr := r.publish(ctx, cp, in.wanted, in.list(), now)
	if pub == nil {
		return ctrl.Result{}, pubErr
	}
	in.unpublished, in.documents = pub.waits, pub.unserved
	plan := planIssuers(in)
	out, err := r.reconcile(ctx, cp, plan)
	err = errors.Join(pubErr, err)
	if out == nil {
		return ctrl.Result{}, err
	}
	controlled, readErr := r.controlled(ctx, cp)
	if readErr != nil {
		return ctrl.Result{}, errors.Join(err, readErr)
	}
	reduction, readErr := r.trustReduction(ctx, cp, plan.in.stored)
	if readErr != nil {
		return ctrl.Result{}, errors.Join(err, readErr)
	}
	left := cmp.Or(out.template, plan.in.stored)
	accounts := lodiav1alpha1.ServiceAccountStatus{Issuers: plan.left(left)}
	components, readErr := r.components(ctx, cp, controlled, out.rendered, reduction, len(contract.SteppingIssuers(accounts.Issuers)) > 0)
	if readErr != nil {
		return ctrl.Result{}, errors.Join(err, readErr)
	}
	condition := plan.notes(cp, out.condition, accounts.Issuers, left, out.pending, out.decided)
	if statusErr := r.applyStatus(ctx, cp, stored, out.endpoint, components, accounts, condition, out.routes, out.balancer); statusErr != nil || err != nil {
		return ctrl.Result{}, errors.Join(err, statusErr)
	}
	requeueAfter := out.requeueAfter
	for _, again := range []time.Duration{plan.requeue, pub.requeue, exitsAfter(slices.Collect(maps.Values(controlled)), time.Now())} {
		if again > 0 && (requeueAfter == 0 || requeueAfter > again) {
			requeueAfter = again
		}
	}
	if out.routes != nil && out.routes.Status != metav1.ConditionTrue && (requeueAfter == 0 || requeueAfter > time.Minute) {
		requeueAfter = time.Minute
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

// outcome is what a pass reports.
// A nil one writes no status and comes with the error that stopped the pass, and a refusal has both.
type outcome struct {
	endpoint *lodiav1alpha1.EndpointStatus
	// rendered is endpoint once the granted revision has written the API server's Deployment for it.
	rendered *lodiav1alpha1.EndpointStatus
	// template is the API server's Deployment as the pass wrote it, nil if it did not.
	template *appsv1.Deployment
	// pending are the issuers whose JWT authenticators the pass leaves out, once it has decided them.
	pending      []string
	decided      bool
	condition    metav1.Condition
	routes       *metav1.Condition
	balancer     *metav1.Condition
	requeueAfter time.Duration
}

// reconcile publishes the endpoint before it waits for anything: PKI waits for it, and Workloads for PKI.
// Every path returns a published one again, since applyStatus removes one that it is not given.
func (r *Reconciler) reconcile(ctx context.Context, cp *lodiav1alpha1.ControlPlane, plan *issuers) (*outcome, error) {
	services := parts(cp)
	objects := make([]client.Object, 0, len(services))
	for _, p := range services {
		objects = append(objects, p.svc)
	}
	if held, requeueAfter, err := r.controlledElsewhere(ctx, cp, objects...); err != nil || held != nil {
		if err != nil {
			return nil, err
		}
		condition, err := r.refusing(ctx, cp, *held, nil)
		if err != nil {
			return nil, err
		}
		return &outcome{endpoint: published(cp), condition: condition, routes: keptRoutes(cp, *held), balancer: balancerOf(cp, *held), requeueAfter: requeueAfter}, nil
	}
	sent := false
	var named []string
	var refusals error
	for _, p := range services {
		applied, err := r.apply(ctx, cp, p.svc)
		switch {
		case apistatus.Refused(err):
			named, refusals = append(named, kindAndName(p.svc)), errors.Join(refusals, err)
		case err != nil:
			return nil, err
		}
		sent = sent || applied
	}
	if len(named) > 0 {
		refused := refusedObjects(named)
		condition, countErr := r.refusing(ctx, cp, refused, nil)
		balancer, readErr := r.refusedBalancer(ctx, cp, refused)
		if countErr != nil || readErr != nil {
			return nil, errors.Join(refusals, countErr, readErr)
		}
		return &outcome{endpoint: published(cp), condition: condition, routes: keptRoutes(cp, refused), balancer: balancer}, refusals
	}
	tried := &trial{}
	if r.trying(cp) {
		for _, p := range parts(cp) {
			if err := r.try(ctx, tried, p.svc); err != nil {
				return nil, err
			}
		}
	}
	switch {
	case cp.Spec.Endpoint.LoadBalancer != nil:
		endpoint, balancer, unknown := loadBalancer(cp, services)
		// A held pass that sent neither Service has taken up no edit.
		if kept := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); kept != nil && !sent {
			balancer = tried.on(balancer)
			balancer.ObservedGeneration = kept.ObservedGeneration
		}
		var waiting *metav1.Condition
		switch {
		case len(unknown) == 1:
			waiting = new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for an address of the load balancer of Service "+unknown[0]+", which LoadBalancerReady says"))
		case len(unknown) > 1:
			waiting = new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for addresses of the load balancers of Services "+strings.Join(unknown, ", ")+", which LoadBalancerReady says"))
		}
		out, err := r.rollout(ctx, cp, plan, endpoint, waiting, 0, tried)
		if out != nil {
			out.balancer = &balancer
		}
		return out, errors.Join(err, tried.refusals)
	case cp.Spec.Endpoint.NodePort != nil:
		endpoint, waiting, err := r.nodePortEndpoint(ctx, cp, services[0].svc, services[1].svc, tried)
		if err != nil {
			return nil, err
		}
		// Again after a minute, since no event tells of a node.
		out, err := r.rollout(ctx, cp, plan, endpoint, waiting, time.Minute, tried)
		return out, errors.Join(err, tried.refusals)
	}
	endpoint, waiting, routes, routesErr := r.gateway(ctx, cp)
	if routes == nil {
		return nil, routesErr
	}
	out, err := r.rollout(ctx, cp, plan, endpoint, waiting, 0, tried)
	if out != nil {
		out.routes = routes
	}
	return out, errors.Join(routesErr, err, tried.refusals)
}

func (r *Reconciler) rollout(ctx context.Context, cp *lodiav1alpha1.ControlPlane, plan *issuers, endpoint *lodiav1alpha1.EndpointStatus, waiting *metav1.Condition, requeueAfter time.Duration, tried *trial) (*outcome, error) {
	var rendered *lodiav1alpha1.EndpointStatus
	var template *appsv1.Deployment
	report := func(condition metav1.Condition) *outcome {
		return &outcome{endpoint: endpoint, rendered: rendered, template: template, condition: condition, requeueAfter: requeueAfter}
	}
	if waiting != nil {
		return report(*waiting), nil
	}
	in, waiting, err := r.inputs(ctx, cp, plan, endpoint, tried)
	if err != nil {
		return nil, err
	}
	if waiting != nil {
		return report(*waiting), nil
	}
	deployments, all, grant := objects(in, plan.checked)
	stopped, template, err := r.writeObjects(ctx, cp, endpoint, all, grant, tried, !in.waited)
	if stopped != nil || err != nil {
		return stopped, err
	}
	if r.held(cp) {
		count := func() (metav1.Condition, error) {
			return r.availability(ctx, cp, deployments, in.note), nil
		}
		if in.unknownReport != "" || in.waited {
			count = func() (metav1.Condition, error) { return r.count(ctx, cp) }
		}
		c, asIs, err := r.heldAvailability(cp, count, in.waited)
		if err != nil {
			return nil, err
		}
		if r.trying(cp) && !asIs {
			*c = tried.over(*c, in.refused+in.served)
		}
		return report(*c), nil
	}
	rendered = endpoint
	if in.unknownReport != "" {
		return report(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, in.unknownReport)), nil
	}
	c := authenticated(r.availability(ctx, cp, deployments, in.note), in.refused+in.served)
	if in.refused != "" {
		c.ObservedGeneration = statuswrite.Described(cp, c.Type)
	}
	out := report(c)
	out.pending, out.decided = in.pending, true
	return out, nil
}

func authenticated(c metav1.Condition, refused string) metav1.Condition {
	if refused == "" {
		return c
	}
	return statuswrite.Refusing(c, metav1.Condition{Reason: lodiav1alpha1.ReasonAuthenticationInvalid, Message: refused})
}

type inputs struct {
	rendering rendering
	config    []*corev1.ConfigMap
	// note is what availability says of a controller manager at 0 replicas.
	note string
	// unknownReport is imagesOf's second message: only the API server's Deployment is then written.
	unknownReport string
	// refused is refusal's message, and served what validated adds to it.
	refused string
	served  string
	pending []string
	// waited says that the pass goes on past a condition that it waits for, only to try the grant, and writes nothing.
	waited bool
}

func (r *Reconciler) inputs(ctx context.Context, cp *lodiav1alpha1.ControlPlane, plan *issuers, endpoint *lodiav1alpha1.EndpointStatus, tried *trial) (*inputs, *metav1.Condition, error) {
	if granted(cp) == "" {
		return nil, new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, "waiting for Lifecycle to set status.target.operatorRevision")), nil
	}
	images, message, unknownReport := imagesOf(cp)
	if message != "" {
		if r.held(cp) {
			// Not retried, since under this revision no pass gets past this wait.
			waiting, err := r.wait(ctx, cp, r.holding(cp), false, tried)
			return nil, waiting, err
		}
		return nil, new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, message)), nil
	}
	if a := cp.Spec.Addons; a != nil && a.Konnectivity != nil {
		var err error
		if images, err = versions.PinKonnectivity(images, a.Konnectivity.Version); err != nil {
			return nil, nil, err
		}
	}
	waited := false
	for _, input := range []struct{ condition, reason string }{
		{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ReasonWaitingForCertificates},
		{lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ReasonWaitingForDatastore},
	} {
		if statuswrite.TrueAt(cp, input.condition) {
			continue
		}
		if !r.triesPast(cp) {
			message := fmt.Sprintf("%s is not True for generation %d", input.condition, cp.Generation)
			waiting, err := r.wait(ctx, cp, newCondition(metav1.ConditionFalse, input.reason, message), r.held(cp), tried)
			return nil, waiting, err
		}
		waited = true
	}
	if len(cp.Status.Datastore.EtcdServers) == 0 {
		waiting, err := r.wait(ctx, cp, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "waiting for the Datastore controller to publish status.datastore.etcdServers"), r.held(cp), tried)
		return nil, waiting, err
	}
	config, hashed, err := configMaps(cp)
	if err != nil {
		return nil, nil, err
	}
	if r.held(cp) {
		if hashed, err = r.storedFiles(ctx, cp, hashed); err != nil {
			return nil, nil, err
		}
	}
	hashes, unhashed, err := r.hashes(ctx, cp, hashed)
	if err != nil {
		return nil, nil, err
	}
	if len(unhashed) > 0 {
		message := "waiting for PKI to write the Secrets the control plane reads once, with their data hash: " + strings.Join(unhashed, ", ")
		waiting, err := r.wait(ctx, cp, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, message), r.held(cp), tried)
		return nil, waiting, err
	}
	reduction, err := r.trustReduction(ctx, cp, plan.in.stored)
	if err != nil {
		return nil, nil, err
	}
	refused, err := r.refusal(cp, plan.checked, config)
	if err != nil {
		return nil, nil, err
	}
	pending := pendingIssuers(plan, refused)
	config, served, err := r.validated(ctx, cp, plan, refused, pending, config, hashed)
	if err != nil {
		return nil, nil, err
	}
	if unknownReport != "" {
		if config, err = r.withoutStoredSchedulerFile(ctx, cp, config); err != nil {
			return nil, nil, err
		}
	}
	unmet, note, err := r.release(ctx, cp)
	if err != nil {
		return nil, nil, err
	}
	held := false
	if len(unmet) > 0 {
		ran, err := r.ran(ctx, cp)
		if err != nil {
			return nil, nil, err
		}
		held = !ran
	}
	return &inputs{
		rendering: rendering{
			cp:          cp,
			images:      images,
			signerImage: r.SignerImage,
			execImage:   r.ExecImage,
			revision:    r.Revision,
			endpoint:    endpoint,
			etcd:        cp.Status.Datastore.EtcdServers,
			hashes:      hashes,
			network:     r.Network,
			defaults:    r.Resources,
			issuers:     plan.render,
			held:        held,
			reduction:   reduction,
		},
		config:        config,
		note:          note,
		unknownReport: unknownReport,
		refused:       refused,
		served:        served,
		pending:       pending,
		waited:        waited,
	}, nil, nil
}

// configMapData is the most bytes the API server takes in a ConfigMap's data
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/validation/validation.go#L8215-L8217).
const configMapData = 1 << 20

func (r *Reconciler) refusal(cp *lodiav1alpha1.ControlPlane, issuers []string, config []*corev1.ConfigMap) (string, error) {
	file := named(config, cp, "authentication-config").Data[authenticationFile]
	// The refusal of a ConfigMap would keep the Deployment that mounts it from being written.
	if size := len(file); size > configMapData {
		return notWritten + fmt.Sprintf("its file of %d bytes does not fit the %d a ConfigMap holds", size, configMapData), nil
	}
	err := r.validate(cp, file, issuers, named(config, cp, "egress-selector").Data[egressFile])
	var invalid *authnconfig.Invalid
	if !errors.As(err, &invalid) {
		return "", err
	}
	return notWritten + invalid.Error(), nil
}

// pendingIssuers are named by a JWT authenticator while some replica may still accept them for ServiceAccounts, and kube-apiserver refuses that
// (https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/apis/apiserver/validation/validation.go#L151-L156).
// They wait until a template without them has rolled out.
func pendingIssuers(plan *issuers, refused string) []string {
	if refused != "" {
		return nil
	}
	var out []string
	for _, url := range plan.accepted() {
		if !slices.Contains(plan.checked, url) && slices.Contains(plan.in.jwt, url) {
			out = append(out, url)
		}
	}
	return out
}

const (
	notWritten = "the authentication configuration of spec.apiServer.authentication is not written: "
	servesLast = "; the API server serves its last valid configuration"
	servesNone = "; the API server serves no JWT authenticator"
	refuses    = "the API server refuses "
	inTheLog   = "; the reason is in Lodia's log"
	keeps      = "another owner keeps "
)

// validated is config with the authentication file that the pass writes.
// When the spec's is refused or has to wait, the stored one stays if it passes authnconfig.Validate under every issuer that a replica may accept.
// Else one is written without any JWT authenticator, or without those that wait.
// The string says what the API server then serves.
func (r *Reconciler) validated(ctx context.Context, cp *lodiav1alpha1.ControlPlane, plan *issuers, refused string, pending []string, config, hashed []*corev1.ConfigMap) ([]*corev1.ConfigMap, string, error) {
	if refused == "" && len(pending) == 0 {
		return config, "", nil
	}
	replacement := named(hashed, cp, "authentication-config")
	if len(pending) > 0 {
		jwt, err := jwtAuthenticators(cp)
		if err != nil {
			return nil, "", err
		}
		data, err := authentication(slices.DeleteFunc(jwt, func(a apiserverv1.JWTAuthenticator) bool { return slices.Contains(pending, a.Issuer.URL) }))
		if err != nil {
			return nil, "", err
		}
		replacement = configMap(cp, "authentication-config", authenticationFile, data)
	}
	written := slices.Clone(config)
	written[slices.IndexFunc(written, func(c *corev1.ConfigMap) bool { return c.Name == replacement.Name })] = replacement
	kept := slices.DeleteFunc(slices.Clone(config), func(c *corev1.ConfigMap) bool { return c.Name == replacement.Name })
	serves := servesNone
	if refused == "" {
		serves = ""
	}
	stored := &corev1.ConfigMap{}
	err := r.Reader.Get(ctx, client.ObjectKeyFromObject(replacement), stored)
	switch {
	case apierrors.IsNotFound(err):
		return written, serves, nil
	case err != nil:
		return nil, "", fmt.Errorf("read ConfigMap %s: %w", replacement.Name, err)
	case metav1.IsControlledBy(stored, cp):
		err := r.validate(cp, stored.Data[authenticationFile], plan.accepted(), named(config, cp, "egress-selector").Data[egressFile])
		if _, invalid := errors.AsType[*authnconfig.Invalid](err); invalid {
			break
		}
		if err != nil {
			return nil, "", err
		}
		if file, err := authnconfig.Decode([]byte(stored.Data[authenticationFile])); err == nil && len(file.JWT) > 0 && serves != "" {
			serves = servesLast
		}
		return kept, serves, nil
	}
	// A held pass does not write it, and so cannot tell what is served.
	if r.held(cp) {
		serves = ""
	}
	return written, serves, nil
}

// storedFiles hashes these two files as stored: a Deployment that a held pass creates mounts those, and the grant's write has to roll it.
// It reads on every held pass, not only when the cache shows no Deployment: one deleted after that look would be created with the spec's hash.
func (r *Reconciler) storedFiles(ctx context.Context, cp *lodiav1alpha1.ControlPlane, hashed []*corev1.ConfigMap) ([]*corev1.ConfigMap, error) {
	out := slices.Clone(hashed)
	for _, suffix := range []string{"audit-policy", "scheduler-config"} {
		file := named(out, cp, suffix)
		if file == nil {
			continue
		}
		stored := &corev1.ConfigMap{}
		switch err := r.Reader.Get(ctx, client.ObjectKeyFromObject(file), stored); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("read ConfigMap %s: %w", file.Name, err)
		case ownership.ControlledElsewhere(stored, cp) == nil:
			out[slices.Index(out, file)] = stored
		}
	}
	return out, nil
}

// withoutStoredSchedulerFile is for a pass that leaves the scheduler where it is: that one would read a changed file at its next restart, and nothing checks that its version can.
// A held pass must not try the write either, or a refusal would hold the grant for nothing.
func (r *Reconciler) withoutStoredSchedulerFile(ctx context.Context, cp *lodiav1alpha1.ControlPlane, config []*corev1.ConfigMap) ([]*corev1.ConfigMap, error) {
	file := named(config, cp, "scheduler-config")
	stored, err := r.stored(ctx, cp, file.DeepCopy())
	if err != nil {
		return nil, err
	}
	if !stored {
		return config, nil
	}
	return slices.DeleteFunc(slices.Clone(config), func(c *corev1.ConfigMap) bool { return c == file }), nil
}

func (r *Reconciler) validate(cp *lodiav1alpha1.ControlPlane, data string, issuers []string, egress string) error {
	listed, err := json.Marshal(issuers)
	if err != nil {
		return err
	}
	sum, egressSum := sha256.Sum256([]byte(data)), sha256.Sum256([]byte(egress))
	key := hex.EncodeToString(sum[:]) + "/" + string(listed) + "/" + hex.EncodeToString(egressSum[:])
	name := client.ObjectKeyFromObject(cp)
	r.validating.Lock()
	kept := r.validations[name]
	i := slices.IndexFunc(kept, func(v validation) bool { return v.key == key })
	r.validating.Unlock()
	if i >= 0 {
		return kept[i].err
	}
	err = authnconfig.Validate([]byte(data), issuers, []byte(egress))
	r.validating.Lock()
	defer r.validating.Unlock()
	if r.validations == nil {
		r.validations = map[types.NamespacedName][]validation{}
	}
	// The last two: a pass asks for the spec's file and, when that is refused, for the stored one.
	r.validations[name] = append([]validation{{key: key, err: err}}, r.validations[name][:min(len(r.validations[name]), 1)]...)
	return err
}

// imagesOf has the controller manager and the scheduler follow what the API server runs (docs/decisions/upgrade-order.md).
// The first message stops the pass.
// The second is about a version outside the table: only the API server then rolls, since nothing else can move that report.
func imagesOf(cp *lodiav1alpha1.ControlPlane) (versions.Images, string, string) {
	target := ""
	if cp.Status.Target != nil {
		target = cp.Status.Target.Version
	}
	images, ok := versions.For(target)
	if !ok {
		if target == "" {
			return versions.Images{}, "waiting for Lifecycle to set status.target.version", ""
		}
		return versions.Images{}, "status.target.version " + target + " is not a version Lodia runs", ""
	}
	running := target
	if c := cp.Status.Components; c != nil && c.APIServer.Version != "" {
		running = c.APIServer.Version
	}
	followed, ok := versions.For(running)
	if !ok {
		return images, "", "status.components.apiServer.version " + running + " is not a version Lodia runs"
	}
	images.ControllerManager, images.Scheduler = followed.ControllerManager, followed.Scheduler
	return images, "", ""
}

// objects returns the Deployments, all that the pass applies, and the API server's Deployment that a held pass tries instead, nil when it is the same.
// The ConfigMaps come before the Deployments, since writeObjects leaves out one that mounts a refused file.
func objects(in *inputs, checked []string) ([]*appsv1.Deployment, []client.Object, *appsv1.Deployment) {
	cp := in.rendering.cp
	deployments := in.rendering.deployments()
	if in.unknownReport != "" {
		deployments = []*appsv1.Deployment{in.rendering.apiServer()}
	}
	var all []client.Object
	for _, c := range in.config {
		all = append(all, c)
	}
	for _, p := range networkPolicies(cp, in.rendering.network) {
		all = append(all, p)
	}
	for _, d := range deployments {
		all = append(all, d)
	}
	for _, b := range podDisruptionBudgets(cp) {
		all = append(all, b)
	}
	if slices.Equal(checked, in.rendering.issuers) {
		return deployments, all, nil
	}
	grant := in.rendering
	grant.issuers = checked
	return deployments, all, grant.apiServer()
}

func isAPIServer(obj client.Object) bool {
	d, ok := obj.(*appsv1.Deployment)
	return ok && d.Labels[lodiav1alpha1.ComponentLabel] == apiServer
}

// writeObjects goes on past an object that the API server refuses.
// Without write, as in a held wait, it only tries the grant's writes. A non-nil outcome ends the pass.
func (r *Reconciler) writeObjects(ctx context.Context, cp *lodiav1alpha1.ControlPlane, endpoint *lodiav1alpha1.EndpointStatus, objects []client.Object, grant *appsv1.Deployment, tried *trial, write bool) (*outcome, *appsv1.Deployment, error) {
	if held, requeueAfter, err := r.controlledElsewhere(ctx, cp, objects...); err != nil || held != nil {
		if err != nil {
			return nil, nil, err
		}
		condition, err := r.refusing(ctx, cp, *held, tried)
		if err != nil {
			return nil, nil, err
		}
		return &outcome{endpoint: endpoint, condition: condition, requeueAfter: requeueAfter}, nil, nil
	}
	var refused, triedRefused []client.Object
	var refusals error
	var rendered *lodiav1alpha1.EndpointStatus
	var template *appsv1.Deployment
	trying := r.trying(cp)
	for _, obj := range objects {
		// Its restart hash names the content of a ConfigMap that was refused.
		if mountsAny(obj, refused) {
			continue
		}
		render := obj.DeepCopyObject().(client.Object)
		if grant != nil && isAPIServer(obj) {
			render = grant
		}
		if write {
			sent, err := r.apply(ctx, cp, obj)
			if err != nil {
				if !apistatus.Refused(err) {
					return nil, nil, errors.Join(refusals, err)
				}
				refused, refusals = append(refused, obj), errors.Join(refusals, err)
				continue
			}
			if isAPIServer(obj) {
				if sent {
					template = obj.(*appsv1.Deployment)
				}
				if !r.held(cp) {
					rendered = endpoint
				}
			}
		}
		if !trying || mountsAny(render, triedRefused) {
			continue
		}
		before := len(tried.refused)
		if err := r.try(ctx, tried, render); err != nil {
			return nil, nil, errors.Join(refusals, err)
		}
		if len(tried.refused) > before {
			triedRefused = append(triedRefused, render)
		}
	}
	if len(refused) > 0 {
		names := make([]string, 0, len(refused))
		for _, obj := range refused {
			names = append(names, kindAndName(obj))
		}
		condition, countErr := r.refusing(ctx, cp, refusedObjects(names), tried)
		if countErr != nil {
			return nil, nil, errors.Join(refusals, countErr)
		}
		return &outcome{endpoint: endpoint, rendered: rendered, template: template, condition: condition}, nil, refusals
	}
	if write && cp.Spec.HighAvailability == (lodiav1alpha1.HighAvailability{}) {
		if err := r.deletePodDisruptionBudgets(ctx, cp); err != nil {
			return nil, nil, err
		}
	}
	if write && !r.held(cp) && !audited(cp) {
		if err := r.deleteAuditPolicy(ctx, cp, objects); err != nil {
			return nil, nil, err
		}
	}
	return nil, template, nil
}

// deleteAuditPolicy waits until every replica runs a template that does not mount the policy: one of an older template would not start without it.
func (r *Reconciler) deleteAuditPolicy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, objects []client.Object) error {
	i := slices.IndexFunc(objects, isAPIServer)
	if i < 0 {
		return nil
	}
	policy := &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-audit-policy"}}
	d := objects[i].(*appsv1.Deployment)
	if count := rolloutCount(d); count.UpdatedReplicas == nil || *count.UpdatedReplicas != *count.DesiredReplicas {
		return nil
	}
	return r.deleteControlled(ctx, cp, policy)
}

func mountsAny(obj client.Object, refused []client.Object) bool {
	d, ok := obj.(*appsv1.Deployment)
	return ok && slices.ContainsFunc(refused, func(c client.Object) bool {
		_, configMap := c.(*corev1.ConfigMap)
		return configMap && slices.ContainsFunc(d.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool {
			return v.ConfigMap != nil && v.ConfigMap.Name == c.GetName()
		})
	})
}

// release returns what the release of a restored ControlPlane still waits for, and what availability says of its controller manager at 0 replicas.
func (r *Reconciler) release(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]string, string, error) {
	if cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}) {
		return nil, "", nil
	}
	unmet, err := restore.Unreleased(ctx, r.Client, cp)
	if err != nil {
		return nil, "", err
	}
	if !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionAddonsApplied) {
		unmet = append(unmet, fmt.Sprintf("%s is not True for generation %d", lodiav1alpha1.ConditionAddonsApplied, cp.Generation))
	}
	if len(unmet) == 0 {
		return nil, controllerManager + " has 0 of 0 replicas ready", nil
	}
	return unmet, controllerManager + " is held at 0 replicas until the restore is released: " + strings.Join(unmet, "; "), nil
}

// ran says whether the release has happened: a Deployment that asks for replicas records it for good, whoever scaled it.
// The cache can be behind Workloads' own scale-up, so one that it holds at 0, or not at all, is read again live.
func (r *Reconciler) ran(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (bool, error) {
	for _, reader := range []client.Reader{r.Client, r.Reader} {
		d := &appsv1.Deployment{}
		err := reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: deploymentName(cp.Name, controllerManager)}, d)
		if client.IgnoreNotFound(err) != nil {
			return false, err
		}
		if err == nil && metav1.IsControlledBy(d, cp) && ptr.Deref(d.Spec.Replicas, 1) > 0 {
			return true, nil
		}
	}
	return false, nil
}

func refusedObjects(named []string) metav1.Condition {
	return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refuses+strings.Join(named, ", ")+inTheLog)
}

func kindAndName(obj client.Object) string {
	return obj.GetObjectKind().GroupVersionKind().Kind + " " + obj.GetName()
}

// refusing keeps what serves in APIServerReady and adds the refusal, and is the refusal alone while a component has no Deployment
// (docs/decisions/conditions-report-availability.md).
func (r *Reconciler) refusing(ctx context.Context, cp *lodiav1alpha1.ControlPlane, refused metav1.Condition, tried *trial) (metav1.Condition, error) {
	controlled, err := r.controlled(ctx, cp)
	if err != nil || len(controlled) < len(components) {
		return tried.on(refused), err
	}
	counted, err := r.count(ctx, cp)
	if err != nil {
		return metav1.Condition{}, err
	}
	c := tried.on(statuswrite.Refusing(counted, refused))
	c.ObservedGeneration = statuswrite.Described(cp, c.Type)
	return c, nil
}

// refusedBalancer does as refusing for LoadBalancerReady, by the Services that are stored.
func (r *Reconciler) refusedBalancer(ctx context.Context, cp *lodiav1alpha1.ControlPlane, refused metav1.Condition) (*metav1.Condition, error) {
	if cp.Spec.Endpoint.LoadBalancer == nil {
		return nil, nil
	}
	var each []metav1.Condition
	for _, p := range parts(cp) {
		stored := &corev1.Service{}
		switch err := r.Get(ctx, client.ObjectKeyFromObject(p.svc), stored); {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return nil, err
		case !metav1.IsControlledBy(stored, cp):
			continue
		}
		each = append(each, balancerReady(stored, p.named, p.field))
	}
	if len(each) == 0 {
		return as(lodiav1alpha1.ConditionLoadBalancerReady, refused), nil
	}
	balancer := statuswrite.Refusing(balancersReady(each), refused)
	balancer.ObservedGeneration = statuswrite.Described(cp, balancer.Type)
	return &balancer, nil
}

// wait is APIServerReady for a pass that waits and renders nothing.
// It cannot tell whether a refusal has ended, so it keeps one while what runs agrees with its status.
// With retried the first pass after the wait tries the grant.
func (r *Reconciler) wait(ctx context.Context, cp *lodiav1alpha1.ControlPlane, waiting metav1.Condition, retried bool, tried *trial) (*metav1.Condition, error) {
	c, asIs, err := keep(cp, waiting, retried, func() (metav1.Condition, error) { return r.count(ctx, cp) })
	// What the trial found never ends a condition that is kept, or each pass would append it again.
	if err != nil || asIs {
		return c, err
	}
	return new(tried.over(*c, "")), nil
}

func keep(cp *lodiav1alpha1.ControlPlane, waiting metav1.Condition, retried bool, count func() (metav1.Condition, error)) (*metav1.Condition, bool, error) {
	previous := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	if previous == nil {
		return &waiting, false, nil
	}
	refused := slices.Contains(contract.Refusals(), previous.Reason)
	if !refused && !reportsAvailability(*previous) {
		if previous.ObservedGeneration < cp.Generation {
			return previous.DeepCopy(), true, nil
		}
		return &waiting, false, nil
	}
	// One that is not True has the first pass after the wait try the grant.
	if retried && previous.Status != metav1.ConditionTrue {
		return previous.DeepCopy(), true, nil
	}
	counted, err := count()
	if err != nil {
		return nil, false, err
	}
	if refused && counted.Status == previous.Status {
		return previous.DeepCopy(), true, nil
	}
	counted.ObservedGeneration = previous.ObservedGeneration
	return &counted, false, nil
}

// heldAvailability is APIServerReady for a held pass that met no refusal: what runs, at the generation that the condition describes, or the wait for the grant.
func (r *Reconciler) heldAvailability(cp *lodiav1alpha1.ControlPlane, count func() (metav1.Condition, error), waited bool) (*metav1.Condition, bool, error) {
	previous := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	switch {
	case previous == nil:
		return new(r.holding(cp)), false, nil
	// An older one stays, but for a refusal: the pass has just created its object.
	case !reportsAvailability(*previous) && previous.ObservedGeneration < cp.Generation && !slices.Contains(contract.Refusals(), previous.Reason):
		return previous.DeepCopy(), true, nil
	// A wait has created nothing, so over an older refusal it counts what runs.
	case !reportsAvailability(*previous) && (!waited || previous.ObservedGeneration == cp.Generation):
		return new(r.holding(cp)), false, nil
	}
	counted, err := count()
	if err != nil {
		return nil, false, err
	}
	counted.ObservedGeneration = previous.ObservedGeneration
	return &counted, false, nil
}

func reportsAvailability(c metav1.Condition) bool {
	switch c.Reason {
	case lodiav1alpha1.ReasonReady, lodiav1alpha1.ReasonUnavailable, lodiav1alpha1.ReasonProgressDeadlineExceeded, lodiav1alpha1.ReasonRefusedBeforeHold:
		return true
	case lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonAuthenticationInvalid,
		lodiav1alpha1.ReasonDiscoveryUnsupported, lodiav1alpha1.ReasonTooManyIssuers:
		// One that is False counts nothing: a component had no Deployment, or it stands over the wait for the grant (over in trial.go).
		return c.Status == metav1.ConditionTrue
	}
	return false
}

func (r *Reconciler) count(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (metav1.Condition, error) {
	controlled, err := r.controlled(ctx, cp)
	if err != nil {
		return metav1.Condition{}, err
	}
	_, note, err := r.release(ctx, cp)
	if err != nil {
		return metav1.Condition{}, err
	}
	return r.availability(ctx, cp, slices.Collect(maps.Values(controlled)), note), nil
}

func (r *Reconciler) availability(ctx context.Context, cp *lodiav1alpha1.ControlPlane, deployments []*appsv1.Deployment, note string) metav1.Condition {
	return availability(deployments, note, controllerManagerHeld(cp), r.exits(ctx, cp, deployments))
}

func newReplicaUnavailable(d *appsv1.Deployment) bool {
	count := rolloutCount(d)
	return count.UpdatedReplicas != nil && *count.UpdatedReplicas < d.Status.UpdatedReplicas
}

// exitsAfter is how soon to look for the exit of a new replica that is not available.
// The time doubles with each look, as the kubelet's does between restarts, from 10 seconds to five minutes
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kubelet.go#L172-L173, https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/apis/config/v1beta1/defaults.go#L45).
func exitsAfter(deployments []*appsv1.Deployment, now time.Time) time.Duration {
	var again time.Duration
	for _, d := range deployments {
		if !newReplicaUnavailable(d) {
			continue
		}
		next := exitsAgain
		if i := slices.IndexFunc(d.Status.Conditions, func(c appsv1.DeploymentCondition) bool { return c.Type == appsv1.DeploymentProgressing }); i >= 0 {
			// Past its deadline, by default ten minutes
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/apps/v1/defaults.go#L69-L72),
			// a rollout has waited long enough for this.
			next = exitsAtMost
			// lastUpdateTime is when the rollout last progressed
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/progress.go#L63-L84).
			if c := d.Status.Conditions[i]; c.Reason != timedOutReason {
				next = min(exitsAtMost, max(exitsAgain, now.Sub(c.LastUpdateTime.Time)+exitsAgain))
			}
		}
		if again == 0 || next < again {
			again = next
		}
	}
	return again
}

func (r *Reconciler) exits(ctx context.Context, cp *lodiav1alpha1.ControlPlane, deployments []*appsv1.Deployment) map[string]string {
	out := map[string]string{}
	for _, d := range deployments {
		component := d.Labels[lodiav1alpha1.ComponentLabel]
		if !newReplicaUnavailable(d) || !slices.Contains(components, component) {
			continue
		}
		pods, err := r.currentPods(ctx, cp, d, component)
		if err != nil {
			// The pass that exitsAfter brings reads them again.
			logf.FromContext(ctx).Error(err, "read the pods of a new replica not available", "component", component)
			continue
		}
		if exit := newestExit(pods, component); exit != "" {
			out[component] = exit
		}
	}
	return out
}

// currentPods reads live, since the cache holds no pod of a component.
func (r *Reconciler) currentPods(ctx context.Context, cp *lodiav1alpha1.ControlPlane, d *appsv1.Deployment, component string) ([]corev1.Pod, error) {
	sets := &appsv1.ReplicaSetList{}
	if err := r.Reader.List(ctx, sets, client.InNamespace(cp.Namespace), client.MatchingLabels(podLabels(cp.Name, component))); err != nil {
		return nil, err
	}
	// Of two with d's template the Deployment controller keeps the oldest
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/util/deployment_util.go#L624-L638, https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/controller_utils.go#L1228-L1237).
	slices.SortFunc(sets.Items, func(a, b appsv1.ReplicaSet) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), strings.Compare(a.Name, b.Name))
	})
	i := slices.IndexFunc(sets.Items, func(rs appsv1.ReplicaSet) bool {
		return metav1.IsControlledBy(&rs, d) && sameTemplate(rs.Spec.Template, d.Spec.Template)
	})
	if i < 0 {
		return nil, nil
	}
	labels := podLabels(cp.Name, component)
	labels[appsv1.DefaultDeploymentUniqueLabelKey] = sets.Items[i].Labels[appsv1.DefaultDeploymentUniqueLabelKey]
	pods := &corev1.PodList{}
	// An evicted pod is Failed, and stays.
	if err := r.Reader.List(ctx, pods, client.InNamespace(cp.Namespace), client.MatchingLabels(labels),
		client.MatchingFieldsSelector{Selector: fields.OneTermNotEqualSelector("status.phase", string(corev1.PodFailed))}, client.Limit(componentPods)); err != nil {
		return nil, err
	}
	return pods.Items, nil
}

func sameTemplate(a, b corev1.PodTemplateSpec) bool {
	a.Labels, b.Labels = maps.Clone(a.Labels), maps.Clone(b.Labels)
	delete(a.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	delete(b.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	return equality.Semantic.DeepEqual(a, b)
}

func newestExit(pods []corev1.Pod, component string) string {
	var newest *corev1.Pod
	var container string
	var ended *corev1.ContainerStateTerminated
	for i := range pods {
		pod := &pods[i]
		name, t := lastExit(pod, component)
		if t == nil || !pod.DeletionTimestamp.IsZero() || podReady(pod) || newest != nil && !newer(pod, newest) {
			continue
		}
		newest, container, ended = pod, name, t
	}
	if newest == nil {
		return ""
	}
	exited := "pod " + newest.Name
	if container != component {
		exited += "'s " + container
	}
	exit := fmt.Sprintf("%s last exited %d (%s)", exited, ended.ExitCode, ended.Reason)
	// Never quoted, since a pod that an older Lodia rendered without the policy File has its log as its message.
	if slices.Contains(tenantsLogged, container) {
		// The log has the cause of an error, and not of an exit at the memory limit or on the SIGTERM after a failed probe.
		if ended.Reason == exitedOnError {
			exit += "; the reason is in the previous log of its " + container + " container"
		}
		return exit
	}
	if line := exitLine(ended.Message); line != "" {
		exit += ": " + quoted(line)
	}
	return exit
}

func lastExit(pod *corev1.Pod, component string) (string, *corev1.ContainerStateTerminated) {
	var name string
	var last *corev1.ContainerStateTerminated
	if t := terminated(containerStatus(pod.Status.ContainerStatuses, component)); t != nil {
		name, last = component, t
	}
	for i := range pod.Status.InitContainerStatuses {
		status := &pod.Status.InitContainerStatuses[i]
		t := terminated(status)
		j := slices.IndexFunc(pod.Spec.InitContainers, func(c corev1.Container) bool { return c.Name == status.Name })
		sidecar := j >= 0 && ptr.Deref(pod.Spec.InitContainers[j].RestartPolicy, "") == corev1.ContainerRestartPolicyAlways
		// The gate and the scheduler's install end with 0 in every pod that got past them, but a sidecar does so on the SIGTERM after a failed probe.
		if t == nil || !sidecar && t.ExitCode == 0 || last != nil && !t.FinishedAt.After(last.FinishedAt.Time) {
			continue
		}
		name, last = status.Name, t
	}
	return name, last
}

func podReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func newer(a, b *corev1.Pod) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return b.CreationTimestamp.Before(&a.CreationTimestamp)
	}
	return a.Name > b.Name
}

// exitLine looks for a fatal line first, such as kube-apiserver prints when a post-start hook fails
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/hooks.go#L201-L204).
// Other goroutines may log after it, and stacks follow a panic.
// Without one it is the last line, where the components print the error that they exit on
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/component-base/cli/run.go#L96-L111).
func exitLine(message string) string {
	lines := strings.Split(strings.TrimRight(message, " \t\r\n"), "\n")
	for _, first := range []*regexp.Regexp{fatalLine, goFatal} {
		if i := slices.IndexFunc(lines, first.MatchString); i >= 0 {
			return strings.TrimSpace(lines[i])
		}
	}
	return strings.TrimSpace(lines[len(lines)-1])
}

// held says whether cp's writes wait for Lifecycle to grant the running revision (docs/decisions/release-by-grant.md).
func (r *Reconciler) held(cp *lodiav1alpha1.ControlPlane) bool {
	return granted(cp) != r.Revision
}

func granted(cp *lodiav1alpha1.ControlPlane) string {
	if cp.Status.Target == nil {
		return ""
	}
	return cp.Status.Target.OperatorRevision
}

func (r *Reconciler) holding(cp *lodiav1alpha1.ControlPlane) metav1.Condition {
	return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget,
		fmt.Sprintf("waiting for Lifecycle to grant the running operator revision %s; status.target.operatorRevision is %s", r.Revision, granted(cp)))
}

func (r *Reconciler) controlledElsewhere(ctx context.Context, cp *lodiav1alpha1.ControlPlane, objects ...client.Object) (*metav1.Condition, time.Duration, error) {
	var held []string
	requeueAfter := 10 * time.Second
	for _, obj := range objects {
		current := cached(obj)
		err := r.Get(ctx, client.ObjectKeyFromObject(obj), current)
		// The cache holds only what carries Lodia's label.
		if apierrors.IsNotFound(err) {
			err = r.Reader.Get(ctx, client.ObjectKeyFromObject(obj), current)
		}
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		owner := ownership.ControlledElsewhere(current, cp)
		if owner == nil {
			continue
		}
		held = append(held, fmt.Sprintf("%s %s by %s %s (UID %s)", obj.GetObjectKind().GroupVersionKind().Kind, obj.GetName(), owner.Kind, owner.Name, owner.UID))
		// The garbage collector soon deletes what a previous ControlPlane kept.
		if !ownership.IsControlPlane(*owner) || owner.Name != cp.Name {
			requeueAfter = time.Minute
		}
	}
	if len(held) == 0 {
		return nil, 0, nil
	}
	slices.Sort(held)
	condition := newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere,
		keeps+strings.Join(held, ", ")+"; Workloads writes none of them until they are gone: the garbage collector deletes a previous ControlPlane's, any other owner's need a person")
	return &condition, requeueAfter, nil
}

// cached is an empty object to read from the cache, which holds ConfigMaps as metadata alone.
func cached(obj client.Object) client.Object {
	if _, ok := obj.(*corev1.ConfigMap); ok {
		m := &metav1.PartialObjectMetadata{}
		m.SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
		return m
	}
	return reflect.New(reflect.TypeOf(obj).Elem()).Interface().(client.Object)
}

type part struct {
	svc *corev1.Service
	// The host that the spec names, the one published, and the spec's field that names it.
	named, published, field string
}

// parts are the API server's Service and then konnectivity's, rendered anew at each call, since an apply fills its object with what is stored.
func parts(cp *lodiav1alpha1.ControlPlane) []part {
	var api, konnectivity string
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil {
		api, konnectivity = string(lb.Host), string(lb.KonnectivityHost())
	}
	return []part{
		{svc: service(cp), named: api, published: cp.Status.Endpoint.APIServer.Host, field: "endpoint.loadBalancer"},
		{svc: konnectivityService(cp), named: konnectivity, published: cp.Status.Endpoint.Konnectivity.Host, field: "endpoint.loadBalancer.konnectivity"},
	}
}

// published builds a load balancer's endpoint again, since all but its hosts follows from the spec.
func published(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.EndpointStatus {
	lb := cp.Spec.Endpoint.LoadBalancer
	switch {
	case lb == nil && cp.Status.Endpoint == (lodiav1alpha1.EndpointStatus{}):
		return nil
	case lb == nil:
		return new(cp.Status.Endpoint)
	}
	var hosts []string
	for _, p := range parts(cp) {
		host := discovered(p.named, p.published, nil)
		if host == "" {
			return nil
		}
		hosts = append(hosts, host)
	}
	return atHosts(cp, hosts[0], hosts[1])
}

func atHosts(cp *lodiav1alpha1.ControlPlane, api, konnectivity string) *lodiav1alpha1.EndpointStatus {
	inCluster := lodiav1alpha1.HostPort{Host: api, Port: lodiav1alpha1.APIServerServicePort}
	if cp.Spec.Endpoint.NodeProxy() {
		inCluster = lodiav1alpha1.HostPort{Host: cp.Spec.AdvertiseAddress(), Port: kubernetesPort}
	}
	return &lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: api, Port: lodiav1alpha1.APIServerServicePort},
		Konnectivity: lodiav1alpha1.HostPort{Host: konnectivity, Port: konnectivityPort},
		InCluster:    inCluster,
	}
}

func loadBalancer(cp *lodiav1alpha1.ControlPlane, services []part) (*lodiav1alpha1.EndpointStatus, metav1.Condition, []string) {
	var hosts, unknown []string
	var each []metav1.Condition
	for _, p := range services {
		host := discovered(p.named, p.published, p.svc.Status.LoadBalancer.Ingress)
		if host == "" {
			unknown = append(unknown, p.svc.Name)
		}
		hosts = append(hosts, host)
		each = append(each, balancerReady(p.svc, p.named, p.field))
	}
	var endpoint *lodiav1alpha1.EndpointStatus
	if len(unknown) == 0 {
		endpoint = atHosts(cp, hosts[0], hosts[1])
	}
	return endpoint, balancersReady(each), unknown
}

// discovered keeps the published host while the load balancer reports it, or reports none: certificates, kubeconfigs and every joined kubelet and agent name it.
// A new one is rather a host name than an IP address, since a name outlives its addresses.
func discovered(named, published string, ingress []corev1.LoadBalancerIngress) string {
	if named != "" {
		return named
	}
	first := slices.IndexFunc(ingress, func(in corev1.LoadBalancerIngress) bool { return in.Hostname != "" || in.IP != "" })
	reports := func(in corev1.LoadBalancerIngress) bool { return in.Hostname == published || sameIP(in.IP, published) }
	if first < 0 || published != "" && slices.ContainsFunc(ingress, reports) {
		return published
	}
	return cmp.Or(ingress[first].Hostname, ingress[first].IP)
}

var balancerRank = []string{lodiav1alpha1.ReasonWaitingForLoadBalancer, lodiav1alpha1.ReasonAddressMismatch, lodiav1alpha1.ReasonUnverified, lodiav1alpha1.ReasonReady}

func balancersReady(each []metav1.Condition) metav1.Condition {
	ranked := slices.Clone(each)
	slices.SortStableFunc(ranked, func(a, b metav1.Condition) int {
		return cmp.Compare(slices.Index(balancerRank, a.Reason), slices.Index(balancerRank, b.Reason))
	})
	var messages []string
	for _, c := range ranked {
		if c.Status == ranked[0].Status {
			messages = append(messages, c.Message)
		}
	}
	return balancerCondition(ranked[0].Status, ranked[0].Reason, strings.Join(messages, "; "))
}

func balancerReady(svc *corev1.Service, host, field string) metav1.Condition {
	var ips, addresses []string
	for _, in := range svc.Status.LoadBalancer.Ingress {
		if in.Hostname != "" {
			addresses = append(addresses, in.Hostname)
		}
		if in.IP != "" {
			ips, addresses = append(ips, in.IP), append(addresses, in.IP)
		}
	}
	_, notIP := netip.ParseAddr(host)
	of := "the load balancer of Service " + svc.Name
	switch {
	case len(addresses) == 0:
		return balancerCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet")
	case notIP != nil:
		return balancerCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, of+" reports "+listed(addresses))
	case len(ips) == 0:
		return balancerCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonUnverified,
			fmt.Sprintf("%s reports the host names %s and no IP address, so %s.host %s cannot be compared with them", of, listed(addresses), field, host))
	case slices.ContainsFunc(ips, func(ip string) bool { return sameIP(ip, host) }):
		return balancerCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, of+" reports "+field+".host "+host)
	}
	return balancerCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonAddressMismatch,
		fmt.Sprintf("%s reports %s, not %s.host %s: the annotation of %s.annotations that asks the load balancer for it is missing or was ignored", of, listed(ips), field, host, field))
}

// sameIP parses both, since an ingress entry may spell an IP address in a form that is not canonical.
func sameIP(a, b string) bool {
	x, errX := netip.ParseAddr(a)
	y, errY := netip.ParseAddr(b)
	return errX == nil && errY == nil && x == y
}

// maxListed keeps a message short: nothing but the object's size bounds a Service's ingress.
const maxListed = 10

func listed(addresses []string) string {
	if len(addresses) > maxListed {
		return fmt.Sprintf("%s and %d more", strings.Join(addresses[:maxListed], ", "), len(addresses)-maxListed)
	}
	return strings.Join(addresses, ", ")
}

// nodePortEndpoint keeps the published address while any node still has it, Ready or not: the serving certificate, the kubeconfigs and every joined kubelet name it.
func (r *Reconciler) nodePortEndpoint(ctx context.Context, cp *lodiav1alpha1.ControlPlane, api, konnectivity *corev1.Service, tried *trial) (*lodiav1alpha1.EndpointStatus, *metav1.Condition, error) {
	published := ""
	if e := cp.Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
		published = e.APIServer.Host
	}
	range0, err := netip.ParsePrefix(string(cp.Spec.Networking.ServiceCIDRs[0]))
	if err != nil {
		return nil, nil, err
	}
	ipv6 := range0.Addr().Is6()
	host, err := r.nodeAddress(ctx, published, ipv6)
	if err != nil {
		return nil, nil, err
	}
	if host == "" {
		family := "IPv4"
		if ipv6 {
			family = "IPv6"
		}
		waiting, err := r.wait(ctx, cp, newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint,
			"no Ready node of the management cluster has an "+family+" InternalIP, the family of networking.serviceCIDRs[0]"), r.held(cp), tried)
		return new(cp.Status.Endpoint), waiting, err
	}
	return &lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: host, Port: nodePort(api, lodiav1alpha1.APIServerServicePort)},
		Konnectivity: lodiav1alpha1.HostPort{Host: host, Port: nodePort(konnectivity, konnectivityPort)},
		InCluster:    lodiav1alpha1.HostPort{Host: host, Port: nodePort(api, lodiav1alpha1.APIServerServicePort)},
	}, nil, nil
}

func (r *Reconciler) nodeAddress(ctx context.Context, published string, ipv6 bool) (string, error) {
	nodes := &corev1.NodeList{}
	if err := r.Reader.List(ctx, nodes); err != nil {
		return "", err
	}
	slices.SortFunc(nodes.Items, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	first := ""
	for _, node := range nodes.Items {
		var internal []string
		for _, a := range node.Status.Addresses {
			if address, err := netip.ParseAddr(a.Address); a.Type == corev1.NodeInternalIP && err == nil && address.Is6() == ipv6 {
				internal = append(internal, a.Address)
			}
		}
		if published != "" && slices.Contains(internal, published) {
			return published, nil
		}
		ready := slices.ContainsFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool {
			return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
		})
		if first == "" && ready && len(internal) > 0 {
			first = internal[0]
		}
	}
	return first, nil
}

func nodePort(svc *corev1.Service, port int32) int32 {
	if i := slices.IndexFunc(svc.Spec.Ports, func(p corev1.ServicePort) bool { return p.Port == port }); i >= 0 {
		return svc.Spec.Ports[i].NodePort
	}
	return 0
}

func (r *Reconciler) hashes(ctx context.Context, cp *lodiav1alpha1.ControlPlane, config []*corev1.ConfigMap) (map[string]string, []string, error) {
	data := map[string]string{}
	var unhashed []string
	for _, secrets := range restartOnly {
		for _, s := range secrets {
			secret := &metav1.PartialObjectMetadata{}
			secret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
			err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: s.Name(cp.Name)}, secret)
			if client.IgnoreNotFound(err) != nil {
				return nil, nil, err
			}
			data[s.Name(cp.Name)] = secret.Annotations[lodiav1alpha1.DataHashAnnotation]
			if data[s.Name(cp.Name)] == "" {
				unhashed = append(unhashed, s.Name(cp.Name))
			}
		}
	}
	slices.Sort(unhashed)
	return restartHashes(cp.Name, data, config), unhashed, nil
}

// trustReduction is the latest of three times, so that a bundle that is gone, or a cache that is behind, never moves the template back.
func (r *Reconciler) trustReduction(ctx context.Context, cp *lodiav1alpha1.ControlPlane, stored *appsv1.Deployment) (*metav1.Time, error) {
	var latest *metav1.Time
	if c := cp.Status.Components; c != nil {
		latest = c.APIServer.ClientTrustReductionTime
	}
	bundle := &metav1.PartialObjectMetadata{}
	bundle.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ClientCASecret.Name(cp.Name)}, bundle)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	values := []string{bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation]}
	if stored != nil {
		values = append(values, stored.Spec.Template.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation])
	}
	for _, value := range values {
		if at, err := time.Parse(time.RFC3339, value); err == nil && (latest == nil || at.After(latest.Time)) {
			latest = &metav1.Time{Time: at}
		}
	}
	return latest, nil
}

// restartHashes are by component, so that a change rolls only the one that mounts it.
func restartHashes(cp string, data map[string]string, config []*corev1.ConfigMap) map[string]string {
	out := map[string]string{}
	for _, component := range components {
		h := sha256.New()
		for _, c := range config {
			if mountedBy(cp, c) != component {
				continue
			}
			for _, key := range slices.Sorted(maps.Keys(c.Data)) {
				sum := sha256.Sum256([]byte(c.Data[key]))
				h.Write([]byte(c.Name + "/" + key + "=" + hex.EncodeToString(sum[:]) + "\n"))
			}
		}
		for _, s := range restartOnly[component] {
			h.Write([]byte(s.Name(cp) + "=" + data[s.Name(cp)] + "\n"))
		}
		out[component] = hex.EncodeToString(h.Sum(nil))
	}
	return out
}

// controllerManagerHeld says that Health stops the controller manager on purpose
// (docs/decisions/controller-manager-hold.md).
func controllerManagerHeld(cp *lodiav1alpha1.ControlPlane) bool {
	return meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionControllerManagerHeld)
}

// availability counts as available what Lodia stops on purpose (docs/decisions/conditions-report-availability.md).
func availability(deployments []*appsv1.Deployment, held string, leaseHeld bool, exits map[string]string) metav1.Condition {
	var short, stalled []string
	unavailable := false
	for _, component := range components {
		i := slices.IndexFunc(deployments, func(d *appsv1.Deployment) bool { return d.Labels[lodiav1alpha1.ComponentLabel] == component })
		if i < 0 {
			short = append(short, component+" has no Deployment")
			unavailable = true
			continue
		}
		d := deployments[i]
		want := ptr.Deref(d.Spec.Replicas, 1)
		if want == 0 && component == controllerManager && held != "" {
			short = append(short, held)
			continue
		}
		exit, exited := exits[component]
		if leaseHeld && component == controllerManager && d.Status.ReadyReplicas == 0 {
			short = append(short, fmt.Sprintf("%s has 0 of %d replicas ready while Health holds its leader Lease", component, want))
			if exited {
				short = append(short, component+"'s "+exit)
			}
			continue
		}
		if d.Status.ReadyReplicas < want {
			short = append(short, fmt.Sprintf("%s has %d of %d replicas ready", component, d.Status.ReadyReplicas, want))
		}
		if exited {
			short = append(short, component+"'s "+exit)
		}
		unavailable = unavailable || d.Status.ReadyReplicas == 0
		if d.Status.ObservedGeneration == d.Generation && slices.ContainsFunc(d.Status.Conditions, func(c appsv1.DeploymentCondition) bool {
			return c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == timedOutReason
		}) {
			stalled = append(stalled, "the rollout of Deployment "+d.Name+" passed its progress deadline")
		}
	}
	switch {
	// Also while every component serves: Lifecycle fails a change on this reason.
	case len(stalled) > 0:
		status := metav1.ConditionTrue
		if unavailable {
			status = metav1.ConditionFalse
		}
		return newCondition(status, lodiav1alpha1.ReasonProgressDeadlineExceeded, strings.Join(append(stalled, short...), "; "))
	case unavailable:
		return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, strings.Join(short, "; "))
	case len(short) > 0:
		return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.Join(short, "; "))
	}
	return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready")
}

func (r *Reconciler) controlled(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]*appsv1.Deployment, error) {
	out := map[string]*appsv1.Deployment{}
	for _, component := range components {
		d := &appsv1.Deployment{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: deploymentName(cp.Name, component)}, d); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		if metav1.IsControlledBy(d, cp) {
			out[component] = d
		}
	}
	return out, nil
}

// components starts from the previous reports, also for a Deployment that is gone: applyStatus removes what it is not given.
func (r *Reconciler) components(ctx context.Context, cp *lodiav1alpha1.ControlPlane, controlled map[string]*appsv1.Deployment, rendered *lodiav1alpha1.EndpointStatus, reduction *metav1.Time, stepping bool) (*lodiav1alpha1.ComponentsStatus, error) {
	var previous lodiav1alpha1.ComponentsStatus
	if cp.Status.Components != nil {
		previous = *cp.Status.Components
	}
	out := &lodiav1alpha1.ComponentsStatus{}
	for _, component := range components {
		before := *slot(&previous, component)
		d := controlled[component]
		report := rolledOut(d, component, before, rollsFor(cp, component))
		// A new leader's cache can be behind the last roll, and a report that moved back would roll back the controller manager, the scheduler and the addons.
		if before != (lodiav1alpha1.ComponentStatus{}) && report.Rendered != before.Rendered {
			var err error
			if d, err = r.confirmed(ctx, cp, component); err != nil {
				return nil, err
			}
			report = rolledOut(d, component, before, rollsFor(cp, component))
		}
		if stepping && component == apiServer && d != nil && report.UpdatedReplicas != nil {
			// The step waits for every older pod, also one that terminates, which a ReplicaSet does not count
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/replicaset/replica_set_utils.go#L138).
			// A surge reports the new replicas updated beside the old ones
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/rolling.go#L38-L56).
			s := d.Status
			report.UpdatedReplicas = new(max(0, *report.UpdatedReplicas-ptr.Deref(s.TerminatingReplicas, 0)-(s.Replicas-s.UpdatedReplicas)))
		}
		*slot(out, component) = report
		if component == apiServer {
			out.APIServer.ClientTrustReductionTime = rolledOutFor(d, previous.APIServer.ClientTrustReductionTime, reduction)
		}
	}
	if out.APIServer.ComponentStatus != (lodiav1alpha1.ComponentStatus{}) && cp.Spec.Endpoint.NodePort != nil {
		// What the granted revision has rendered, and not what is published: a move that waits for the grant has to show.
		out.APIServer.Endpoint = ptr.Deref(rendered, previous.APIServer.Endpoint)
	}
	if *out == (lodiav1alpha1.ComponentsStatus{}) {
		return nil, nil
	}
	return out, nil
}

// confirmed reads the Deployment live, and gives nil while this ControlPlane controls none.
func (r *Reconciler) confirmed(ctx context.Context, cp *lodiav1alpha1.ControlPlane, component string) (*appsv1.Deployment, error) {
	d := &appsv1.Deployment{}
	switch err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: deploymentName(cp.Name, component)}, d); {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	case !metav1.IsControlledBy(d, cp):
		return nil, nil
	}
	return d, nil
}

func slot(c *lodiav1alpha1.ComponentsStatus, component string) *lodiav1alpha1.ComponentStatus {
	switch component {
	case apiServer:
		return &c.APIServer.ComponentStatus
	case controllerManager:
		return &c.ControllerManager
	}
	return &c.Scheduler
}

// rolledOut reports the version once every replica runs the template.
// Like `kubectl rollout status` it does not wait for old pods that still terminate.
func rolledOut(d *appsv1.Deployment, component string, previous lodiav1alpha1.ComponentStatus, rendered *metav1.Time) lodiav1alpha1.ComponentStatus {
	if d == nil {
		if previous.Rendered == (lodiav1alpha1.Rendered{}) && previous.MemberRestoreDetectionTime == nil {
			return lodiav1alpha1.ComponentStatus{}
		}
		none := lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(0)), ReadyReplicas: new(int32(0))}
		return lodiav1alpha1.ComponentStatus{RolloutCount: none, Rendered: previous.Rendered, MemberRestoreDetectionTime: previous.MemberRestoreDetectionTime}
	}
	status := lodiav1alpha1.ComponentStatus{RolloutCount: rolloutCount(d), Rendered: previous.Rendered, MemberRestoreDetectionTime: previous.MemberRestoreDetectionTime}
	if status.UpdatedReplicas != nil && *status.UpdatedReplicas == *status.DesiredReplicas {
		if version := imageVersion(d, component); version != "" {
			status.Version = version
		}
		// One edited by hand may be longer than the field.
		if stamp := d.Annotations[lodiav1alpha1.OperatorRevisionAnnotation]; stamp != "" && len(stamp) <= maxRevision {
			status.OperatorRevision = stamp
		}
		// Only the time that this pass renders: a cache behind a finished roll shows an older template, which must not move the report back.
		// @todo: stop this roll for a member restored from snapshots once etcd-backup-restore restores with RevisionBump and MarkCompacted; a member that starts empty keeps it (todo.md).
		if rendered != nil && d.Spec.Template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation] == annotated(*rendered) {
			status.MemberRestoreDetectionTime = rendered
		}
	}
	return status
}

// rolledOutFor waits for the last older pod to be gone, since one that terminates still holds its connections.
func rolledOutFor(d *appsv1.Deployment, previous, rendered *metav1.Time) *metav1.Time {
	if d != nil && rendered != nil && rolledOutWhole(d) && d.Spec.Template.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] == annotated(*rendered) {
		return rendered
	}
	return previous
}

// imageVersion takes only a tag that fits the field, or an image edited by hand would have the whole status write refused.
func imageVersion(d *appsv1.Deployment, component string) string {
	i := slices.IndexFunc(d.Spec.Template.Spec.Containers, func(c corev1.Container) bool { return c.Name == component })
	if i < 0 {
		return ""
	}
	named, err := reference.ParseNormalizedNamed(d.Spec.Template.Spec.Containers[i].Image)
	if err != nil {
		return ""
	}
	if tagged, ok := named.(reference.Tagged); ok && len(tagged.Tag()) <= maxVersion && releaseTag.MatchString(tagged.Tag()) {
		return tagged.Tag()
	}
	return ""
}

// rolloutCount counts as updated the available replicas of the template.
// The older ones are taken off, since a surge keeps them available until the new ones are.
func rolloutCount(d *appsv1.Deployment) lodiav1alpha1.RolloutCount {
	s, total := d.Status, ptr.Deref(d.Spec.Replicas, 1)
	count := lodiav1alpha1.RolloutCount{DesiredReplicas: new(total), ReadyReplicas: new(min(s.ReadyReplicas, total))}
	if s.ObservedGeneration == d.Generation {
		count.UpdatedReplicas = new(max(0, min(s.UpdatedReplicas, s.AvailableReplicas-(s.Replicas-s.UpdatedReplicas))))
	}
	return count
}

func (r *Reconciler) deletePodDisruptionBudgets(ctx context.Context, cp *lodiav1alpha1.ControlPlane) error {
	for _, component := range components {
		b := &policyv1.PodDisruptionBudget{
			TypeMeta:   metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
			ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: deploymentName(cp.Name, component)},
		}
		if err := r.deleteControlled(ctx, cp, b); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) deleteControlled(ctx context.Context, cp *lodiav1alpha1.ControlPlane, obj client.Object) error {
	current := cached(obj)
	if err := r.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(current, cp) {
		return nil
	}
	if err := client.IgnoreNotFound(r.Delete(ctx, current, client.Preconditions{UID: new(current.GetUID())})); err != nil {
		return fmt.Errorf("delete %s: %w", kindAndName(obj), err)
	}
	return nil
}

// apply fills obj with what is stored, and says whether it sent obj whole.
// A held pass sends only a missing object, and to a stored one only the annotations of a repair.
func (r *Reconciler) apply(ctx context.Context, cp *lodiav1alpha1.ControlPlane, obj client.Object) (bool, error) {
	if r.held(cp) {
		repair := repairAnnotations(obj)
		if stored, err := r.stored(ctx, cp, obj); err != nil || stored {
			if err != nil {
				return false, err
			}
			return false, r.repair(ctx, obj, repair)
		}
	}
	applied, err := r.applied(ctx, obj)
	if err != nil {
		return false, err
	}
	return true, runtime.DefaultUnstructuredConverter.FromUnstructured(applied.Object, obj)
}

// applied writes on a held pass, too.
func (r *Reconciler) applied(ctx context.Context, obj client.Object) (*unstructured.Unstructured, error) {
	applied, err := applyConfiguration(obj)
	if err != nil {
		return nil, err
	}
	if err := r.Apply(ctx, client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return nil, fmt.Errorf("apply %s %s: %w", applied.GetKind(), applied.GetName(), err)
	}
	return applied, nil
}

// repairs are the annotations of a pod template that restart a component on a held tenant, too
// (docs/decisions/upgrades-and-maintenance-windows.md).
var repairs = []string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation, lodiav1alpha1.ClientTrustReductionTimeAnnotation}

func repairAnnotations(obj client.Object) map[string]string {
	d, ok := obj.(*appsv1.Deployment)
	if !ok {
		return nil
	}
	values := map[string]string{}
	for _, a := range repairs {
		if v := d.Spec.Template.Annotations[a]; v != "" {
			values[a] = v
		}
	}
	return values
}

// repair patches those annotations alone: an apply of a part of the object would remove Workloads' other fields.
func (r *Reconciler) repair(ctx context.Context, obj client.Object, values map[string]string) error {
	d, ok := obj.(*appsv1.Deployment)
	if !ok {
		return nil
	}
	maps.DeleteFunc(values, func(a, v string) bool { return d.Spec.Template.Annotations[a] == v })
	if len(values) == 0 {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"template": map[string]any{"metadata": map[string]any{"annotations": values}}}})
	if err != nil {
		return err
	}
	if err := r.Patch(ctx, d, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)); err != nil {
		return fmt.Errorf("patch Deployment %s: %w", d.Name, err)
	}
	return nil
}

// stored fills obj with the object under its name, and says whether there is one.
// One that another owner keeps counts as none, and nothing is read from it.
func (r *Reconciler) stored(ctx context.Context, cp *lodiav1alpha1.ControlPlane, obj client.Object) (bool, error) {
	key := client.ObjectKeyFromObject(obj)
	current := cached(obj)
	err := r.Get(ctx, key, current)
	// The cache can be behind Workloads' own create, and lacks an object that has lost its label.
	if apierrors.IsNotFound(err) {
		err = r.Reader.Get(ctx, key, current)
	}
	gvk := obj.GetObjectKind().GroupVersionKind()
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("read %s %s: %w", gvk.Kind, obj.GetName(), err)
	case ownership.ControlledElsewhere(current, cp) != nil:
		return false, nil
	}
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(current)
	if err != nil {
		return false, err
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(content, obj); err != nil {
		return false, err
	}
	return true, nil
}

func applyConfiguration(obj client.Object) (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	delete(content, "status")
	dropNulls(content)
	return &unstructured.Unstructured{Object: content}, nil
}

// dropNulls removes the null fields that a typed object marshals, such as creationTimestamp, which an apply would claim.
func dropNulls(m map[string]any) {
	for k, v := range m {
		switch v := v.(type) {
		case nil:
			delete(m, k)
		case map[string]any:
			dropNulls(v)
		case []any:
			for _, item := range v {
				if item, ok := item.(map[string]any); ok {
					dropNulls(item)
				}
			}
		}
	}
}

// applyStatus writes all of Workloads' part of the status: a nil endpoint or components removes what is there.
// It leaves in stored what it wrote, which the pass's next write starts from.
func (r *Reconciler) applyStatus(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, endpoint *lodiav1alpha1.EndpointStatus, components *lodiav1alpha1.ComponentsStatus, accounts lodiav1alpha1.ServiceAccountStatus, condition metav1.Condition, routes, balancer *metav1.Condition) error {
	w := statuswrite.Writer{Client: r.Client, Reader: r.Reader, Manager: FieldManager, Events: r.Events, Writes: &r.written}
	written, err := statuswrite.Write(ctx, w, stored, func(next *lodiav1alpha1.ControlPlane) {
		next.Status.Endpoint, next.Status.Components, next.Status.ServiceAccount = ptr.Deref(endpoint, lodiav1alpha1.EndpointStatus{}), components, accounts
		for _, c := range []*metav1.Condition{&condition, routes, balancer} {
			if c != nil {
				found := *c
				found.ObservedGeneration = cmp.Or(found.ObservedGeneration, cp.Generation)
				meta.SetStatusCondition(&next.Status.Conditions, found)
			}
		}
	})
	if err != nil {
		return err
	}
	*stored = *written
	return nil
}

func newCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: status, Reason: reason, Message: message}
}

func as(conditionType string, c metav1.Condition) *metav1.Condition {
	c.Type = conditionType
	return &c
}

func routesCondition(status metav1.ConditionStatus, reason, message string) *metav1.Condition {
	return as(lodiav1alpha1.ConditionRoutesReady, newCondition(status, reason, message))
}

func balancerCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: status, Reason: reason, Message: message}
}

func balancerOf(cp *lodiav1alpha1.ControlPlane, service metav1.Condition) *metav1.Condition {
	if cp.Spec.Endpoint.LoadBalancer == nil {
		return nil
	}
	return as(lodiav1alpha1.ConditionLoadBalancerReady, service)
}

// keptRoutes is RoutesReady for a pass that stops at a Service.
// A first pass's Reconciling gives way to the Service's reason: it would come first in Ready, and hide what waits for a person.
func keptRoutes(cp *lodiav1alpha1.ControlPlane, service metav1.Condition) *metav1.Condition {
	if cp.Spec.Endpoint.Gateway == (lodiav1alpha1.GatewayEndpoint{}) {
		return nil
	}
	if kept := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionRoutesReady); kept != nil && kept.Reason != lodiav1alpha1.ReasonReconciling {
		return kept.DeepCopy()
	}
	return as(lodiav1alpha1.ConditionRoutesReady, service)
}
