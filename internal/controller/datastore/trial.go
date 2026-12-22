// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/objectwrite"
)

// trying also takes a condition that is not True, since its message can hide a refusal.
func trying(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	return c != nil && (c.Status != metav1.ConditionTrue || slices.Contains(contract.Refusals(), c.Reason))
}

// grant is the Etcd that the grant's first pass would apply over the one that a held pass has.
func (r *Reconciler) grant(ctx context.Context, p *pass, applied *etcddruid.Store) (objectwrite.Object, error) {
	class := p.class
	if p.keep {
		class = nil
	}
	render, _ := r.Druid.Render(p.cp, class, p.namespaceUID, p.generation, applied, p.claims, p.rollout, p.members, r.Resources)
	render.Stamp(r.Revision)
	content, err := render.Content()
	return objectwrite.Object{
		Render: content, Grant: content, Named: sent(p, render),
		Explain: func(refused error) (string, error) { return r.whyRefused(ctx, render, refused) },
	}, err
}
