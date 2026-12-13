// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statusapply"
)

// trial is what a held pass learns by dry run of the writes that its grant
// would send (docs/decisions/held-writes-by-dry-run.md).
type trial struct {
	// untried are objects without a verdict, since one of webhooks takes no dry
	// run.
	refused, untried, webhooks []string
	refusals                   error
}

func (r *Reconciler) trying(cp *lodiav1alpha1.ControlPlane) bool {
	if !r.held(cp) {
		return false
	}
	for _, conditionType := range []string{lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ConditionRoutesReady, lodiav1alpha1.ConditionLoadBalancerReady} {
		// One that is not True may hide a refusal under a reason of its own.
		if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); c != nil && (c.Status != metav1.ConditionTrue || slices.Contains(contract.Refusals(), c.Reason)) {
			return true
		}
	}
	return false
}

// triesPast says whether a wait for CertificatesReady or DatastoreReady tries
// the grant's writes, too. It need not while APIServerReady is itself a wait or
// missing: it then stays other than True, so the first pass after the wait
// tries.
func (r *Reconciler) triesPast(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	return r.trying(cp) && c != nil && (reportsAvailability(*c) || slices.Contains(contract.Refusals(), c.Reason))
}

func (r *Reconciler) try(ctx context.Context, t *trial, obj client.Object) error {
	applied, err := applyConfiguration(obj)
	if err != nil {
		return err
	}
	err = r.Apply(ctx, client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner(FieldManager), client.ForceOwnership, client.DryRunAll)
	switch webhook := apistatus.DryRunUnsupported(err); {
	case err == nil:
	case webhook != "":
		t.untried = append(t.untried, kindAndName(obj))
		if !slices.Contains(t.webhooks, webhook) {
			t.webhooks = append(t.webhooks, webhook)
		}
	case apistatus.Refused(err):
		t.refused = append(t.refused, kindAndName(obj))
		t.refusals = errors.Join(t.refusals, fmt.Errorf("apply %s by dry run: %w", kindAndName(obj), err))
	default:
		return fmt.Errorf("apply %s by dry run: %w", kindAndName(obj), err)
	}
	return nil
}

func (t *trial) on(c metav1.Condition) metav1.Condition {
	if t == nil {
		return c
	}
	var refused, untried string
	if len(t.refused) > 0 {
		refused = "the grant's write of " + strings.Join(t.refused, ", ") + " would be refused: the API server refuses the dry run" + inTheLog
	}
	if len(t.untried) > 0 {
		untried = "the grant's write of " + strings.Join(t.untried, ", ") + " cannot be tried: " + unsupported(t.webhooks)
	}
	return statusapply.Tried(c, refused, untried)
}

func (t *trial) over(c metav1.Condition, refused string) metav1.Condition {
	// Lifecycle grants this wait at once, so a refusal takes a reason of its own,
	// which holds the grant. An object that is only untried holds nothing.
	if c.Reason == lodiav1alpha1.ReasonWaitingForTarget {
		switch {
		case refused != "":
			c.Reason = lodiav1alpha1.ReasonAuthenticationInvalid
		case t != nil && len(t.refused) > 0:
			c.Reason = lodiav1alpha1.ReasonRefused
		}
	}
	return t.on(authenticated(c, refused))
}

func unsupported(webhooks []string) string {
	answers := make([]string, 0, len(webhooks))
	for _, w := range webhooks {
		answers = append(answers, apistatus.Unsupported(w))
	}
	return strings.Join(answers, ", ")
}
