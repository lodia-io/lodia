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
)

// Tries says whether Try would ask about o.
// A held pass asks unless its condition on record is True and names no refusal: one that is not True may hide a refusal under a reason of its own.
// Any other asks only about what it looked at, while a refusal is on record or stands against o, so that creating a tenant costs no dry run.
func (p *Pass) Tries(o Object) bool {
	c, id := meta.FindStatusCondition(p.controlPlane.Status.Conditions, o.Condition), objectOf(o.Render)
	refusal := c != nil && slices.Contains(contract.Refusals(), c.Reason)
	if !p.held {
		return p.looked[id] && (refusal || p.stopped(id))
	}
	return refusal || o.Condition == "" || c == nil || c.Status != metav1.ConditionTrue
}

// Try sends by dry run what the next write would send, but for what the pass has just created or could not write
// (docs/decisions/held-writes-by-dry-run.md).
// It comes after the last write of the pass: a webhook that hangs takes its time again on every one, since no dry run is remembered.
// Only a held pass keeps RefusedBeforeHold, since no other waits for a grant.
// Its error holds the refusals and the dry runs that got no answer.
func (p *Pass) Try(ctx context.Context, objects ...Object) error {
	var errs []error
	for _, o := range objects {
		id, granted := objectOf(o.Render), o.Render
		if o.Grant != nil {
			granted = o.Grant
		}
		if !p.Tries(o) || p.settled[id] || p.made[id] && o.Grant == nil || len(p.unwrittenFiles(granted)) > 0 {
			continue
		}
		v, err := p.try(ctx, o, granted)
		errs = append(errs, err)
		if v == nil || !p.held && v.reason == lodiav1alpha1.ReasonRefusedBeforeHold {
			continue
		}
		p.remember(o, *v)
		if v.reason == lodiav1alpha1.ReasonRefused {
			p.unwritten[id] = Result{}
		}
	}
	return errors.Join(errs...)
}

// try returns no verdict for a dry run without an answer.
func (p *Pass) try(ctx context.Context, o Object, granted client.Object) (*verdict, error) {
	v := &verdict{name: cmp.Or(o.Named, kindAndName(granted)), tried: true}
	sent, err := content(granted)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("apply %s by dry run: %w", v.name, err)
	}
	// A dry run writes nothing, so it needs no lock, and the pass's own request to etcd-druid has moved the version of the Etcd.
	sent.SetResourceVersion("")
	found := p.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(sent), client.FieldOwner(p.Manager), client.ForceOwnership, client.DryRunAll)
	if found == nil {
		return v, nil
	}
	if webhook := apistatus.DryRunUnsupported(found); webhook != "" {
		v.reason, v.why = lodiav1alpha1.ReasonRefusedBeforeHold, apistatus.Unsupported(webhook)
		return v, nil
	}
	err = fmt.Errorf("apply %s by dry run: %w", v.name, found)
	if !refused(found) {
		return nil, err
	}
	v.reason, v.why = lodiav1alpha1.ReasonRefused, apistatus.Why(found)
	return v, err
}
