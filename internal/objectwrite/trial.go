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

// Tries says whether Try would ask about o: it leaves out one whose condition on record is True and names no refusal.
// A condition that is not True may hide a refusal under a reason of its own.
func (p *Pass) Tries(o Object) bool {
	c := meta.FindStatusCondition(p.controlPlane.Status.Conditions, o.Condition)
	return p.held && (o.Condition == "" || c == nil || c.Status != metav1.ConditionTrue || slices.Contains(contract.Refusals(), c.Reason))
}

// Try sends by dry run what the grant would send, but for what the pass has just created or could not write
// (docs/decisions/held-writes-by-dry-run.md).
// It comes after the last write of the pass: a webhook that hangs takes its time again on every one, since no dry run is remembered.
// Its error holds the refusals, for the log, and the dry runs that got no answer.
func (p *Pass) Try(ctx context.Context, objects ...Object) error {
	var errs []error
	for _, o := range objects {
		id, granted := objectOf(o.Render), o.Render
		if o.Grant != nil {
			granted = o.Grant
		}
		if !p.Tries(o) || p.settled[id] || p.made[id] && o.Grant == nil || slices.ContainsFunc(files(granted), func(file object) bool { return p.unwritten[file] }) {
			continue
		}
		v, err := p.try(ctx, o, granted)
		errs = append(errs, err)
		if v == nil {
			continue
		}
		p.remember(o, *v)
		if v.reason == lodiav1alpha1.ReasonRefused {
			p.unwritten[id] = true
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
	var unexplained error
	v.reason = lodiav1alpha1.ReasonRefused
	v.why, unexplained = o.explain(ctx, found)
	return v, errors.Join(err, unexplained)
}
