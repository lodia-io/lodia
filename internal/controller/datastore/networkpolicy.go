// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/objectwrite"
)

// applyEtcdPolicy comes last, so that a webhook that hangs on NetworkPolicies leaves the Etcd its time.
func (r *Part) applyEtcdPolicy(ctx context.Context, p *pass) error {
	policy, err := r.Druid.NetworkPolicy(p.cp, p.etcd, r.OperatorNamespace, r.Network)
	if err != nil {
		return err
	}
	content, err := consistency.Content(policy)
	if err != nil {
		return err
	}
	members := objectwrite.Object{Render: content, Condition: lodiav1alpha1.ConditionDatastoreReady}
	p.tries = append(p.tries, members)
	_, failed := p.apply(ctx, members)
	return failed
}
