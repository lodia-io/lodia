// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package statuswrite

import (
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

// Found is what a pass found of what one condition reports.
type Found struct {
	// Counted is the condition of what exists, and nil while a part of it is not there.
	Counted *metav1.Condition
	// Awaited is what the pass waits for, and nil where it failed instead.
	Awaited *metav1.Condition
	// Behind says that the pass did not take up the whole generation: it is held, it failed, or a step is still to come.
	Behind bool
	// Refused are the refusals that stand, the reason of the first before the others'.
	Refused []metav1.Condition
	// Untold are the reasons under which a refusal on record stands, since this process has not yet learnt that it is over.
	Untold []string
	// Notes end the message and stop nothing.
	// The first reason among them takes the place of Ready, and one of contract.Refusals that of any after it there.
	Notes []metav1.Condition
}

// Report is the one rule by which a condition is made of what a pass found (docs/decisions/conditions-report-availability.md).
// It returns nil where recorded, the condition on record, stays as it is.
func Report(recorded *metav1.Condition, generation int64, found Found) *metav1.Condition {
	if recorded != nil && stands(*recorded, found) {
		return nil
	}
	var c metav1.Condition
	switch {
	case found.Counted != nil:
		c = *found.Counted
		for i, refused := range found.Refused {
			if i > 0 {
				refused.Reason = found.Refused[0].Reason
			}
			c = Refusing(c, refused)
		}
	case len(found.Refused) > 0:
		messages := make([]string, 0, len(found.Refused))
		for _, refused := range found.Refused {
			messages = append(messages, refused.Message)
		}
		c = metav1.Condition{Reason: found.Refused[0].Reason, Message: strings.Join(messages, "; ")}
	case found.Awaited != nil:
		c = *found.Awaited
	default:
		return nil
	}
	c.ObservedGeneration = generation
	if found.Counted == nil {
		c.Status = metav1.ConditionFalse
	} else if recorded != nil && (found.Behind || found.Awaited != nil || len(found.Refused) > 0) {
		c.ObservedGeneration = recorded.ObservedGeneration
	}
	for _, note := range found.Notes {
		if c.Status == metav1.ConditionTrue && (c.Reason == lodiav1alpha1.ReasonReady && note.Reason != "" || outranks(note.Reason, c.Reason)) {
			c.Reason = note.Reason
		}
		c.Message += "; " + note.Message
	}
	return &c
}

// stands says that recorded names a refusal that nothing found contradicts, as after a change of the leader.
func stands(recorded metav1.Condition, found Found) bool {
	status := metav1.ConditionFalse
	if found.Counted != nil {
		status = found.Counted.Status
	}
	return slices.Contains(found.Untold, recorded.Reason) && recorded.Status == status &&
		(len(found.Refused) == 0 || outranks(recorded.Reason, found.Refused[0].Reason)) &&
		!slices.ContainsFunc(found.Notes, func(note metav1.Condition) bool { return outranks(note.Reason, recorded.Reason) })
}

// outranks says that reason and than are both refusals, and that reason comes first.
func outranks(reason, than string) bool {
	ranks := contract.Refusals()
	rank := slices.Index(ranks, reason)
	return rank >= 0 && rank < slices.Index(ranks, than)
}
