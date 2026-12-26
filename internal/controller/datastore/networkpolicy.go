// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/api/meta"
	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/objectwrite"
)

// applyEtcdPolicies comes last, so that a webhook that hangs on NetworkPolicies leaves the Etcd its time.
func (r *Part) applyEtcdPolicies(ctx context.Context, p *pass) error {
	members, err := r.Druid.NetworkPolicy(p.cp, p.etcd, r.OperatorNamespace, r.Network)
	if err != nil {
		return err
	}
	policies := []*networkingv1ac.NetworkPolicyApplyConfiguration{members}
	if p.current != nil {
		jobs, err := r.Druid.JobPolicies(p.cp, r.Network)
		if err != nil {
			return err
		}
		policies = append(policies, jobs...)
	}
	return applyPolicies(ctx, p, policies...)
}

// applyJobPolicies comes before a first Etcd alone, since a restore's copy needs its policy.
func (r *Part) applyJobPolicies(ctx context.Context, p *pass) error {
	if p.current != nil {
		return nil
	}
	policies, err := r.Druid.JobPolicies(p.cp, r.Network)
	if err != nil {
		return err
	}
	p.failed = errors.Join(p.failed, applyPolicies(ctx, p, policies...))
	return nil
}

func applyPolicies(ctx context.Context, p *pass, policies ...*networkingv1ac.NetworkPolicyApplyConfiguration) error {
	// The stored rules may be what cuts a single etcd off from its bucket, and a release waits for that (docs/decisions/release-by-grant.md).
	backup := meta.FindStatusCondition(p.cp.Status.Conditions, lodiav1alpha1.ConditionBackupReady)
	cutOff := p.etcd != nil && p.etcd.Members() == 1 && backup != nil && backup.Reason == lodiav1alpha1.ReasonBackupFailed
	objects := make([]objectwrite.Object, 0, len(policies))
	for _, policy := range policies {
		content, err := consistency.Content(policy)
		if err != nil {
			return err
		}
		objects = append(objects, objectwrite.Object{Render: content, Condition: lodiav1alpha1.ConditionDatastoreReady, Always: cutOff})
	}
	p.tries = append(p.tries, objects...)
	_, failed := p.apply(ctx, objects...)
	return failed
}
