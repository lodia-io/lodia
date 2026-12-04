// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"

	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/ownership"
)

func (r *Reconciler) applyMembersPolicy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, tried *trial) (*metav1.Condition, error) {
	policy, err := r.Druid.NetworkPolicy(cp, etcd, r.OperatorNamespace, r.Network)
	if err != nil {
		return nil, err
	}
	return r.applyNetworkPolicy(ctx, cp, policy, tried)
}

// applyJobPolicies writes the NetworkPolicies of the etcd's Jobs, which a
// restore's copy needs before the first Etcd exists, and keeps in p what
// keeps either from being written.
func (r *Reconciler) applyJobPolicies(ctx context.Context, p *pass) error {
	policies, err := r.Druid.JobPolicies(p.cp, r.Network)
	if err != nil {
		return err
	}
	for _, policy := range policies {
		blocked, err := r.applyNetworkPolicy(ctx, p.cp, policy, p.tried)
		if blocked == nil && err != nil {
			return err
		}
		if blocked != nil {
			p.jobPolicies = append(p.jobPolicies, *blocked)
		}
		p.refusal = errors.Join(p.refusal, err)
	}
	return nil
}

// applyNetworkPolicy writes policy, one of the etcd's NetworkPolicies. It
// finds the policy by name, labelled or not, as the Etcd is found, never
// writes over one another owner keeps, and while the pass is held writes it
// only when it is missing, sending it by dry run into tried when that is set.
// The first result says why the policy is not written, the second carries a
// refusal for the log.
func (r *Reconciler) applyNetworkPolicy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, policy *networkingv1ac.NetworkPolicyApplyConfiguration, tried *trial) (*metav1.Condition, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: *policy.Name}
	current := &networkingv1.NetworkPolicy{}
	err := r.Get(ctx, key, current)
	if apierrors.IsNotFound(err) {
		err = r.Reader.Get(ctx, key, current)
	}
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return nil, err
	default:
		if ref := ownership.ControlledElsewhere(current, cp); ref != nil {
			held := notReady(lodiav1alpha1.ReasonObjectsControlledElsewhere,
				fmt.Sprintf("another owner keeps NetworkPolicy %s by %s %s (UID %s); the Datastore controller writes it once it is gone: the garbage collector deletes a previous ControlPlane's, any other owner's needs a person",
					key.Name, ref.Kind, ref.Name, ref.UID))
			return &held, nil
		}
		if r.held(cp) {
			if tried == nil {
				return nil, nil
			}
			return nil, tried.answer("NetworkPolicy "+key.Name, r.Apply(ctx, policy, client.FieldOwner(FieldManager), client.ForceOwnership, client.DryRunAll), inTheLog)
		}
	}
	if err := r.Apply(ctx, policy, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		err = fmt.Errorf("apply NetworkPolicy %s: %w", key.Name, err)
		if apistatus.Refused(err) {
			refused := notReady(lodiav1alpha1.ReasonRefused, "the API server refuses NetworkPolicy "+key.Name+"; the reason is in Lodia's log")
			return &refused, err
		}
		return nil, err
	}
	return nil, nil
}
