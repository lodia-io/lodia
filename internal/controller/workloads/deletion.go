// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
)

// Ending is what a pass over a deletion finds of the API servers.
type Ending struct {
	// Ended says that none of them runs any more, so that their etcd may go.
	Ended bool
	// Refused is what the API server refused to change.
	// That is no error: beside one a pass returns no time to come back, and the back-off would stretch every wait after it.
	Refused []apistatus.Refusal
	Err     error
}

// End has the API servers of a deleted ControlPlane end while their etcd serves, and a cloud take their load balancers down meanwhile (docs/decisions/api-servers-end-before-etcd.md).
// Each step is taken whatever became of the others.
func (p *Parts) End(ctx context.Context, cp *lodiav1alpha1.ControlPlane) *Ending {
	out := &Ending{}
	// First, since a webhook may hang at each of the Services.
	ended, err := p.endAPIServers(ctx, cp)
	out.Ended = ended
	out.take(ctx, "Deployment "+deploymentName(cp.Name, apiServer), err)
	for _, name := range []string{lodiav1alpha1.APIServerServiceName(cp.Name), lodiav1alpha1.KonnectivityServiceName(cp.Name)} {
		out.take(ctx, "Service "+name, p.deleteBalancer(ctx, cp, name))
	}
	return out
}

func (e *Ending) take(ctx context.Context, object string, err error) {
	switch {
	case apistatus.Refused(err):
		logf.FromContext(ctx).Error(err, "the API server refuses a step of the deletion", "object", object)
		e.Refused = append(e.Refused, apistatus.Refusal{Object: object, Why: apistatus.Why(err)})
	case err != nil:
		e.Err = errors.Join(e.Err, fmt.Errorf("%s: %w", object, err))
	}
}

// endAPIServers scales to 0 and does not delete, so that the Deployment's own status says when the last pod has ended.
func (p *Parts) endAPIServers(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (bool, error) {
	d, err := p.deployment(ctx, cp, apiServer)
	if err != nil || d == nil {
		return err == nil, err
	}
	if d.DeletionTimestamp.IsZero() && ptr.Deref(d.Spec.Replicas, 1) != 0 {
		scaled := d.DeepCopy()
		scaled.Spec.Replicas = new(int32(0))
		if err := p.Patch(ctx, scaled, client.MergeFromWithOptions(d, client.MergeFromWithOptimisticLock{}), client.FieldOwner(contract.BuilderFieldManager)); err != nil {
			return false, consistency.Locked(client.IgnoreNotFound(err))
		}
		d = scaled
	}
	return noneRuns(d), nil
}

// noneRuns reads the spec, too: the status of a Deployment made a moment ago counts no pod yet.
// A missing terminatingReplicas is none, as in rolledOutWhole.
func noneRuns(d *appsv1.Deployment) bool {
	s := d.Status
	return ptr.Deref(d.Spec.Replicas, 1) == 0 && s.ObservedGeneration == d.Generation && s.Replicas == 0 && ptr.Deref(s.TerminatingReplicas, 0) == 0
}

// deleteBalancer sends no second delete to a Service that a cloud's finalizer holds.
func (p *Parts) deleteBalancer(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string) error {
	svc := &corev1.Service{}
	if err := p.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, svc); err != nil {
		return client.IgnoreNotFound(err)
	}
	if svc.Spec.Type != corev1.ServiceTypeLoadBalancer || !svc.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(svc, cp) {
		return nil
	}
	return client.IgnoreNotFound(p.Delete(ctx, svc, client.Preconditions{UID: &svc.UID}))
}
