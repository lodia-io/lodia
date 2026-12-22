// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/objectwrite"
)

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

// triesPast says whether a wait for CertificatesReady or DatastoreReady tries the grant's writes, too.
// It need not while APIServerReady is itself a wait or missing: it then stays other than True, so the first pass after the wait tries.
func (r *Reconciler) triesPast(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
	return r.trying(cp) && c != nil && (reportsAvailability(*c) || slices.Contains(contract.Refusals(), c.Reason))
}

// over ends a condition that a held pass builds anew with refused, Lodia's own refusal, and with what the trial found.
func over(tried *objectwrite.Trial, c metav1.Condition, refused string) metav1.Condition {
	// Lifecycle grants this wait at once, so a refusal takes a reason of its own, which holds the grant.
	// An object that is only untried holds nothing.
	if c.Reason == lodiav1alpha1.ReasonWaitingForTarget {
		switch {
		case refused != "":
			c.Reason = lodiav1alpha1.ReasonAuthenticationInvalid
		case tried.Refused():
			c.Reason = lodiav1alpha1.ReasonRefused
		}
	}
	return tried.On(authenticated(c, refused))
}
