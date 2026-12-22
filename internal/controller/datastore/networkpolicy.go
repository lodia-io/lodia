// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectwrite"
)

// applyMembersPolicy returns, beside a condition, the refusal for the log.
func (r *Reconciler) applyMembersPolicy(ctx context.Context, p *pass, etcd *etcddruid.Store) (blocked *metav1.Condition, refused, failed error) {
	policy, err := r.Druid.NetworkPolicy(p.cp, etcd, r.OperatorNamespace, r.Network)
	if err != nil {
		return nil, nil, err
	}
	conditions, refused, failed := applyPolicies(ctx, p, policy)
	if len(conditions) > 0 {
		blocked = &conditions[0]
	}
	return blocked, refused, failed
}

// applyJobPolicies comes before there is an Etcd, since a restore's copy needs its policy.
func (r *Reconciler) applyJobPolicies(ctx context.Context, p *pass) error {
	policies, err := r.Druid.JobPolicies(p.cp, r.Network)
	if err != nil {
		return err
	}
	p.jobPolicies, p.refusal, p.failed = applyPolicies(ctx, p, policies...)
	return nil
}

// applyPolicies returns a condition for each policy that another owner keeps or the API server refuses.
func applyPolicies(ctx context.Context, p *pass, policies ...*networkingv1ac.NetworkPolicyApplyConfiguration) (blocked []metav1.Condition, refused, failed error) {
	objects := make([]objectwrite.Object, 0, len(policies))
	for _, policy := range policies {
		content, err := consistency.Content(policy)
		if err != nil {
			return nil, nil, err
		}
		objects = append(objects, objectwrite.Object{Render: content})
	}
	p.tries = append(p.tries, objects...)
	results := p.writes.Apply(ctx, objects...)
	for _, result := range results {
		switch {
		case result.Owner != nil:
			blocked = append(blocked, notReady(lodiav1alpha1.ReasonObjectsControlledElsewhere, objectwrite.Foreign(writer, result)))
		case result.Refused != nil:
			blocked = append(blocked, notReady(lodiav1alpha1.ReasonRefused, "the API server refuses "+result.Name+"; the reason is in Lodia's log"))
		}
	}
	refused, failed = objectwrite.Errors(results)
	return blocked, refused, failed
}
