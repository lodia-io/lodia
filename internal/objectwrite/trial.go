// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
)

// Trial is what a held pass learns by dry run of the writes that its grant would send
// (docs/decisions/held-writes-by-dry-run.md).
type Trial struct {
	verdicts []verdict
	// Refusals are for the log.
	Refusals error
}

// tries leaves out an object whose condition on record is True and names no refusal.
// One that is not True may hide a refusal under a reason of its own.
func (p *Pass) tries(o Object) bool {
	c := meta.FindStatusCondition(p.controlPlane.Status.Conditions, o.Condition)
	return p.held && (o.Condition == "" || c == nil || c.Status != metav1.ConditionTrue || slices.Contains(contract.Refusals(), c.Reason))
}

// Try sends by dry run what the grant would send, but for what the pass has just created or could not write.
// It comes after the last write of the pass: a webhook that hangs takes its time again on every one, since no dry run is remembered.
// Its error is a dry run that got no answer.
func (p *Pass) Try(ctx context.Context, tried *Trial, objects ...Object) error {
	for _, o := range objects {
		id, granted := objectOf(o.Render), o.Render
		if o.Grant != nil {
			granted = o.Grant
		}
		if !p.tries(o) || p.settled[id] || p.made[id] && o.Grant == nil || slices.ContainsFunc(files(granted), func(file object) bool { return p.unwritten[file] }) {
			continue
		}
		sent, err := content(granted)
		if err != nil {
			return err
		}
		// A dry run writes nothing, so it needs no lock, and the pass's own request to etcd-druid has moved the version of the Etcd.
		sent.SetResourceVersion("")
		found := p.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(sent), client.FieldOwner(p.Manager), client.ForceOwnership, client.DryRunAll)
		v, err := tried.answer(o, granted, found)
		if err != nil {
			return err
		}
		p.remember(o, v)
		if v.reason == lodiav1alpha1.ReasonRefused {
			p.unwritten[id] = true
		}
	}
	return nil
}

// answer returns an err that is no answer.
func (t *Trial) answer(o Object, granted client.Object, found error) (v verdict, err error) {
	v = verdict{name: cmp.Or(o.Named, kindAndName(granted)), tried: true, why: inTheLog}
	switch webhook := apistatus.DryRunUnsupported(found); {
	case found == nil:
		return v, nil
	case webhook != "":
		v.reason, v.why = lodiav1alpha1.ReasonRefusedBeforeHold, apistatus.Unsupported(webhook)
	case !refused(found):
		return v, fmt.Errorf("apply %s by dry run: %w", v.name, found)
	default:
		t.Refusals = errors.Join(t.Refusals, fmt.Errorf("apply %s by dry run: %w", v.name, found))
		v.reason = lodiav1alpha1.ReasonRefused
		if o.Explain != nil {
			v.why, err = o.Explain(found)
		}
	}
	t.verdicts = append(t.verdicts, v)
	return v, err
}

// On is c with what the trial found at its end.
func (t *Trial) On(c metav1.Condition) metav1.Condition {
	for _, r := range refusals(t.verdicts) {
		// What is refused already gives the reason.
		if slices.Contains(contract.Refusals(), c.Reason) {
			r.Reason = c.Reason
		}
		c = statuswrite.Refusing(c, r)
	}
	return c
}
