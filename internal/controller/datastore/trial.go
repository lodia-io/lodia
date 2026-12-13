// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/statusapply"
)

const inTheLog = "; the reason is in Lodia's log"

// trial is what the dry run of the grant's writes found
// (docs/decisions/held-writes-by-dry-run.md). A webhook keeps the untried ones
// from any verdict.
type trial struct {
	refused, untried, webhooks []string
	refusals                   error
}

// trying also takes a condition that is not True, since its message can hide a
// refusal.
func trying(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	return c != nil && (c.Status != metav1.ConditionTrue || slices.Contains(contract.Refusals(), c.Reason))
}

// answer returns an error that is no answer of the API server's.
func (t *trial) answer(named string, err error, why string) error {
	switch webhook := apistatus.DryRunUnsupported(err); {
	case err == nil:
	case webhook != "":
		t.untried = append(t.untried, named)
		if !slices.Contains(t.webhooks, webhook) {
			t.webhooks = append(t.webhooks, webhook)
		}
	case apistatus.Refused(err):
		t.refused = append(t.refused, "the grant's write of "+named+" would be refused: the API server refuses the dry run"+why)
		t.refusals = errors.Join(t.refusals, fmt.Errorf("apply %s by dry run: %w", named, err))
	default:
		return fmt.Errorf("apply %s by dry run: %w", named, err)
	}
	return nil
}

func (r *Reconciler) tryEtcd(ctx context.Context, p *pass, applied *etcddruid.Store) error {
	class := p.class
	if p.keep {
		class = nil
	}
	render, _ := r.Druid.Render(p.cp, class, p.namespaceUID, p.generation, applied, p.claims, p.rollout, p.members, r.Resources)
	render.Stamp(r.Revision)
	err := r.Druid.Try(ctx, r.Client, FieldManager, render)
	if replaced(err) {
		return err
	}
	var why string
	var heldErr error
	if apistatus.Refused(err) {
		why, heldErr = r.whyRefused(ctx, render, err)
	}
	return errors.Join(p.tried.answer(sent(p, render), err, why), heldErr)
}

func (t *trial) on(c metav1.Condition) metav1.Condition {
	if t == nil {
		return c
	}
	var untried string
	if len(t.untried) > 0 {
		answers := make([]string, 0, len(t.webhooks))
		for _, w := range t.webhooks {
			answers = append(answers, apistatus.Unsupported(w))
		}
		untried = "the grant's write of " + strings.Join(t.untried, ", ") + " cannot be tried: " + strings.Join(answers, ", ")
	}
	return statusapply.Tried(c, strings.Join(t.refused, "; "), untried)
}
