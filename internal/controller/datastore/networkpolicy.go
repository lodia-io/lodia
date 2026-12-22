// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"

	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/objectwrite"
)

func (r *Part) applyMembersPolicy(ctx context.Context, p *pass) error {
	policy, err := r.Druid.NetworkPolicy(p.cp, p.etcd, r.OperatorNamespace, r.Network)
	if err != nil {
		return err
	}
	return applyPolicies(ctx, p, policy)
}

// applyJobPolicies comes before there is an Etcd, since a restore's copy needs its policy.
func (r *Part) applyJobPolicies(ctx context.Context, p *pass) error {
	policies, err := r.Druid.JobPolicies(p.cp, r.Network)
	if err != nil {
		return err
	}
	p.failed = errors.Join(p.failed, applyPolicies(ctx, p, policies...))
	return nil
}

func applyPolicies(ctx context.Context, p *pass, policies ...*networkingv1ac.NetworkPolicyApplyConfiguration) error {
	objects := make([]objectwrite.Object, 0, len(policies))
	for _, policy := range policies {
		content, err := consistency.Content(policy)
		if err != nil {
			return err
		}
		objects = append(objects, objectwrite.Object{Render: content, Condition: lodiav1alpha1.ConditionDatastoreReady})
	}
	p.tries = append(p.tries, objects...)
	_, failed := p.apply(ctx, objects...)
	return failed
}
