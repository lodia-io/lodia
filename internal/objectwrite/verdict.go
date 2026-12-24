// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const inTheLog = "; the reason is in Lodia's log"

// verdict is how the last write or dry run of an object ended.
type verdict struct {
	condition string
	name      string
	// reason is empty for an object that nothing stands against.
	reason string
	// tried says that it is of the grant's write, by dry run.
	tried bool
	// why is the owner that keeps the object, or the end of the message of a refusal.
	why string
}

// judge leaves the verdict of an earlier pass where this one got no answer.
func (p *Pass) judge(o Object, result Result) {
	v := verdict{name: cmp.Or(o.Named, result.Name)}
	last, judged := p.remembered(o.id())
	switch {
	case result.Owner != nil:
		v.reason, v.why = lodiav1alpha1.ReasonObjectsControlledElsewhere, keptBy(result)
	case result.Refused != nil:
		v.reason, v.why = lodiav1alpha1.ReasonRefused, cmp.Or(result.Why, inTheLog)
	case result.Failed != nil:
		return
	// The grant sends other content than what this pass has, and only a dry run tells of that.
	case result.Applied && p.held && o.Grant != nil:
		if !last.tried {
			p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { delete(m.verdicts, o.id()) })
		}
		return
	case result.Applied || last.reason == lodiav1alpha1.ReasonObjectsControlledElsewhere:
	// Nothing was asked about its render, and the verdict on what keeps it out stands for both.
	case result.LeftOut && !judged && slices.ContainsFunc(files(o.Render), p.stopped):
	default:
		return
	}
	p.remember(o, v)
}

func (p *Pass) remembered(id object) (v verdict, judged bool) {
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { v, judged = m.verdicts[id] })
	return v, judged
}

// stopped says whether something stands against id.
func (p *Pass) stopped(id object) bool {
	v, _ := p.remembered(id)
	return v.reason != ""
}

func (p *Pass) remember(o Object, v verdict) {
	if v.condition = o.Condition; v.condition == "" {
		return
	}
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { m.verdicts[o.id()] = v })
}

// Whole says that the pass was handed all that conditionType reports: a refusal of what is no longer among it goes.
func (p *Pass) Whole(conditionType string) {
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) {
		m.whole[conditionType] = nil
		for id, condition := range p.rendered {
			if condition == conditionType {
				m.whole[conditionType] = append(m.whole[conditionType], id)
			}
		}
		maps.DeleteFunc(m.verdicts, func(id object, v verdict) bool {
			return v.condition == conditionType && p.rendered[id] != conditionType
		})
	})
}

// Refusals are what stands against the objects of a condition, by the last write or dry run of each, in the order of contract.Refusals.
// Another can stand on record, under one of the reasons untold, until this process has a verdict on every object of a whole render.
func (p *Pass) Refusals(conditionType string) (standing []metav1.Condition, untold []string) {
	var verdicts []verdict
	var complete bool
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) {
		whole, rendered := m.whole[conditionType]
		complete = rendered && !slices.ContainsFunc(whole, func(id object) bool { _, judged := m.verdicts[id]; return !judged })
		for _, v := range m.verdicts {
			if v.condition == conditionType {
				verdicts = append(verdicts, v)
			}
		}
	})
	slices.SortFunc(verdicts, func(a, b verdict) int { return strings.Compare(a.name, b.name) })
	if !complete {
		untold = []string{lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonRefusedBeforeHold}
	}
	return refusals(verdicts), untold
}

// Refused says whether a refusal stands under any condition, whose end no event tells of.
func (p *Pass) Refused() (stands bool) {
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) {
		for _, v := range m.verdicts {
			stands = stands || v.reason != ""
		}
	})
	return stands
}

// refusals are the conditions that verdicts make, one for each reason.
func refusals(verdicts []verdict) []metav1.Condition {
	var kept, untried, webhooks []string
	for _, v := range verdicts {
		switch v.reason {
		case lodiav1alpha1.ReasonObjectsControlledElsewhere:
			kept = append(kept, v.why)
		case lodiav1alpha1.ReasonRefusedBeforeHold:
			untried = append(untried, v.name)
			if !slices.Contains(webhooks, v.why) {
				webhooks = append(webhooks, v.why)
			}
		}
	}
	messages := append(refusedAs(verdicts, false, "the API server refuses ", ""),
		refusedAs(verdicts, true, "the grant's write of ", " would be refused: the API server refuses the dry run")...)
	var out []metav1.Condition
	if len(messages) > 0 {
		out = append(out, metav1.Condition{Reason: lodiav1alpha1.ReasonRefused, Message: strings.Join(messages, "; ")})
	}
	if len(kept) > 0 {
		out = append(out, metav1.Condition{Reason: lodiav1alpha1.ReasonObjectsControlledElsewhere, Message: foreign(kept)})
	}
	if len(untried) > 0 {
		out = append(out, metav1.Condition{Reason: lodiav1alpha1.ReasonRefusedBeforeHold, Message: "the grant's write of " + strings.Join(untried, ", ") + " cannot be tried: " + strings.Join(webhooks, ", ")})
	}
	return out
}

// refusedAs makes one message of all the refusals that end alike.
func refusedAs(verdicts []verdict, tried bool, before, after string) []string {
	var whys, out []string
	names := map[string][]string{}
	for _, v := range verdicts {
		if v.reason != lodiav1alpha1.ReasonRefused || v.tried != tried {
			continue
		}
		if len(names[v.why]) == 0 {
			whys = append(whys, v.why)
		}
		names[v.why] = append(names[v.why], v.name)
	}
	for _, why := range whys {
		out = append(out, before+strings.Join(names[why], ", ")+after+why)
	}
	return out
}
