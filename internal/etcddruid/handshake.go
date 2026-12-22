// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
)

// memoryMu is one for every Engine: a copy of an Engine shares its sightings and looks, and would not share a lock in it.
var memoryMu sync.Mutex

type sighting struct {
	run string
	at  time.Time
}

// look is the served request that the StatefulSet was last read live for.
type look struct {
	etcd    types.UID
	request string
}

func lookFor(etcd *druidv1alpha1.Etcd) look {
	return look{etcd: etcd.UID, request: etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation]}
}

// RequestReconcile asks etcd-druid to reconcile the spec of s.
// With its automatic reconcile off it does so unasked only for a new Etcd
// (etcd-druid@v0.40.1 internal/controller/etcd/reconcile_spec.go#L200-L224).
// The string says what a request waits for. One that the API server refuses returns s beside the error.
func (e *Engine) RequestReconcile(ctx context.Context, c client.Client, live client.Reader, clk clock.PassiveClock, manager string, s *Store) (*Store, string, error) {
	etcd := s.etcd
	// inFlight goes first: it records and drops the sightings.
	if e.inFlight(clk, etcd) || druidv1alpha1.HasReconcileOperationAnnotation(etcd.ObjectMeta) || served(etcd) {
		return s, "", nil
	}
	recorded, ok := etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation]
	asked, _, _ := strings.CutLast(recorded, "/")
	stamp := etcd.Annotations[lodiav1alpha1.OperatorRevisionAnnotation]
	// A new operator revision can come with a new etcd-druid, and the old one would take the request and roll the members to its own render.
	if _, revision, _ := strings.Cut(asked, "/"); !ok || revision != stamp {
		pending, err := e.druidPending(ctx, live)
		if err != nil {
			return nil, "", err
		}
		if pending != "" {
			return s, fmt.Sprintf("etcd-druid is asked to reconcile Etcd %s under operator revision %s once %s", etcd.Name, stamp, pending), nil
		}
	}
	requested := etcd.DeepCopy()
	metav1.SetMetaDataAnnotation(&requested.ObjectMeta, druidv1alpha1.DruidOperationAnnotation, druidv1alpha1.DruidOperationReconcile)
	metav1.SetMetaDataAnnotation(&requested.ObjectMeta, lodiav1alpha1.EtcdReconcileRequestedAnnotation, requestOf(etcd)+"/"+runID(etcd))
	// The lock makes the recorded run ID the last one before the request.
	err := c.Patch(ctx, requested, client.MergeFromWithOptions(etcd, client.MergeFromWithOptimisticLock{}), client.FieldOwner(manager))
	switch {
	case apierrors.IsConflict(err):
		// The next pass asks again.
		return s, "", nil
	case apistatus.Refused(err):
		return s, "", fmt.Errorf("ask etcd-druid to reconcile Etcd %s: %w", etcd.Name, err)
	case err != nil:
		return nil, "", fmt.Errorf("ask etcd-druid to reconcile Etcd %s: %w", etcd.Name, err)
	}
	return &Store{etcd: requested}, "", nil
}

func requestOf(etcd *druidv1alpha1.Etcd) string {
	return fmt.Sprintf("%d/%s", etcd.Generation, etcd.Annotations[lodiav1alpha1.OperatorRevisionAnnotation])
}

func runID(etcd *druidv1alpha1.Etcd) string {
	if last := etcd.Status.LastOperation; last != nil {
		return last.RunID
	}
	return ""
}

// served asks for another run ID than the recorded one.
// The recorded reconcile started before the request, and can remove the annotation without syncing the spec that was asked for.
// Each spec reconcile, a new Etcd's first one too, writes a new run ID and the type Reconcile, and syncs the Etcd that this write returns
// (etcd-druid@v0.40.1 internal/controller/etcd/reconcile_spec.go#L33-L42, #L112-L118, internal/controller/utils/etcdstatus.go#L83-L93).
func served(etcd *druidv1alpha1.Etcd) bool {
	asked, run, ok := strings.CutLast(etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation], "/")
	last := etcd.Status.LastOperation
	return ok && asked == requestOf(etcd) && !druidv1alpha1.HasReconcileOperationAnnotation(etcd.ObjectMeta) && last != nil &&
		last.Type == druidv1alpha1.LastOperationTypeReconcile && last.State == druidv1alpha1.LastOperationStateSucceeded && last.RunID != run
}

// specReconcileBound outlasts one spec reconcile, which writes lastOperation at its start and at its end only
// (etcd-druid@v0.40.1 internal/controller/etcd/reconcile_spec.go#L33-L49).
const specReconcileBound = 3 * time.Minute

// inFlight finds a spec reconcile that started after the last request.
// A request made meanwhile would be lost: it records the run ID of that reconcile, which removes the annotation at its end.
// A reconcile in flight for longer than the bound was left by an etcd-druid that stopped.
// The bound counts from this operator's first sight, since lastUpdateTime is by etcd-druid's clock.
func (e *Engine) inFlight(clk clock.PassiveClock, etcd *druidv1alpha1.Etcd) bool {
	_, run, _ := strings.CutLast(etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation], "/")
	seen, processing := e.sighted(clk, etcd)
	return processing && etcd.Status.LastOperation.RunID != run && clk.Since(seen) < specReconcileBound
}

func (e *Engine) sighted(clk clock.PassiveClock, etcd *druidv1alpha1.Etcd) (time.Time, bool) {
	memoryMu.Lock()
	defer memoryMu.Unlock()
	if e.sightings == nil {
		e.sightings = map[client.ObjectKey]sighting{}
	}
	key, last := client.ObjectKeyFromObject(etcd), etcd.Status.LastOperation
	if last == nil || last.State != druidv1alpha1.LastOperationStateProcessing {
		delete(e.sightings, key)
		return time.Time{}, false
	}
	if s, ok := e.sightings[key]; ok && s.run == last.RunID {
		return s.at, true
	}
	e.sightings[key] = sighting{run: last.RunID, at: clk.Now()}
	return e.sightings[key].at, true
}

// RolloutDue says that s shows a request as served for which the StatefulSet was not read live yet.
// etcd-druid syncs the StatefulSet before it removes its annotation
// (etcd-druid@v0.40.1 internal/controller/etcd/reconciler.go#L119-L142).
// Two watches have no order, so the cached one can still be from before that.
func (e *Engine) RolloutDue(s *Store) bool {
	memoryMu.Lock()
	defer memoryMu.Unlock()
	return served(s.etcd) && e.looks[client.ObjectKeyFromObject(s.etcd)] != lookFor(s.etcd)
}

func (e *Engine) looked(etcd *druidv1alpha1.Etcd) {
	memoryMu.Lock()
	defer memoryMu.Unlock()
	if e.looks == nil {
		e.looks = map[client.ObjectKey]look{}
	}
	e.looks[client.ObjectKeyFromObject(etcd)] = lookFor(etcd)
}

func (e *Engine) Forget(cp types.NamespacedName) {
	memoryMu.Lock()
	defer memoryMu.Unlock()
	key := client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}
	delete(e.sightings, key)
	delete(e.looks, key)
}

// druidPending says what etcd-druid's Deployment lacks until every replica runs the version that the operator was given.
// The cache holds only what Lodia labels, so live must not be it.
func (e *Engine) druidPending(ctx context.Context, live client.Reader) (string, error) {
	key := client.ObjectKey{Namespace: e.Namespace, Name: e.Deployment}
	d := &appsv1.Deployment{}
	if err := live.Get(ctx, key, d); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("Deployment %s exists", key), nil
		}
		return "", fmt.Errorf("read Deployment %s: %w", key, err)
	}
	if !slices.ContainsFunc(d.Spec.Template.Spec.Containers, func(c corev1.Container) bool { return strings.HasSuffix(c.Image, ":"+e.Version) }) {
		return fmt.Sprintf("Deployment %s runs etcd-druid %s", key, e.Version), nil
	}
	s := d.Status
	// As kubectl rollout status counts them
	// (kubernetes/kubernetes@v1.37.1 staging/src/k8s.io/kubectl/pkg/polymorphichelpers/rollout_status.go#L75-L91).
	if s.ObservedGeneration < d.Generation || s.UpdatedReplicas < ptr.Deref(d.Spec.Replicas, 1) || s.Replicas > s.UpdatedReplicas || s.AvailableReplicas < s.UpdatedReplicas {
		return fmt.Sprintf("Deployment %s has rolled out etcd-druid %s to every replica", key, e.Version), nil
	}
	// kubectl does not count these, and they reconcile until they stop.
	if ptr.Deref(s.TerminatingReplicas, 0) > 0 {
		return fmt.Sprintf("no pod of Deployment %s terminates", key), nil
	}
	return "", nil
}
