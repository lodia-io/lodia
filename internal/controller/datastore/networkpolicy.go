// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/objectwrite"
)

// applyEtcdPolicy comes last, so that a webhook that hangs on NetworkPolicies leaves the StatefulSet its time.
func (r *Part) applyEtcdPolicy(ctx context.Context, p *pass) error {
	members := objectwrite.Object{Render: etcd.NetworkPolicy(p.cp, r.OperatorNamespace, r.Network), Condition: lodiav1alpha1.ConditionDatastoreReady}
	p.tries = append(p.tries, members)
	_, failed := p.apply(ctx, members)
	return failed
}
