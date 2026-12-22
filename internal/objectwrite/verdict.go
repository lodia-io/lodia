// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite

import (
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
	// why is the owner that keeps the object, or the end of the message of a dry run.
	why string
}

// judge leaves the verdict of an earlier pass where this one got no answer.
func (p *Pass) judge(o Object, result Result) {
	v := verdict{name: result.Name}
	last, judged := p.remembered(objectOf(o.Render))
	switch {
	case result.Owner != nil:
		v.reason, v.why = lodiav1alpha1.ReasonObjectsControlledElsewhere, keptBy(result)
	case result.Refused != nil:
		v.reason = lodiav1alpha1.ReasonRefused
	case result.Failed != nil:
		return
	case result.Applied || last.reason == lodiav1alpha1.ReasonObjectsControlledElsewhere:
	// Nothing was asked about it, and the verdict on what keeps it out stands for both.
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
	p.Memory.of(client.ObjectKeyFromObject(p.controlPlane), func(m *memory) { m.verdicts[objectOf(o.Render)] = v })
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
// They are complete once this process has a verdict on every object of a whole render.
func (p *Pass) Refusals(conditionType string) (standing []metav1.Condition, complete bool) {
	var verdicts []verdict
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
	return refusals(verdicts), complete
}

// refusals are the conditions that verdicts make, one for each reason.
func refusals(verdicts []verdict) []metav1.Condition {
	var refused, kept, untried, webhooks, whys []string
	tried := map[string][]string{}
	for _, v := range verdicts {
		switch {
		case v.reason == lodiav1alpha1.ReasonObjectsControlledElsewhere:
			kept = append(kept, v.why)
		case v.reason == lodiav1alpha1.ReasonRefusedBeforeHold:
			untried = append(untried, v.name)
			if !slices.Contains(webhooks, v.why) {
				webhooks = append(webhooks, v.why)
			}
		case v.reason == lodiav1alpha1.ReasonRefused && v.tried:
			if len(tried[v.why]) == 0 {
				whys = append(whys, v.why)
			}
			tried[v.why] = append(tried[v.why], v.name)
		case v.reason == lodiav1alpha1.ReasonRefused:
			refused = append(refused, v.name)
		}
	}
	var messages []string
	if len(refused) > 0 {
		messages = append(messages, "the API server refuses "+strings.Join(refused, ", ")+inTheLog)
	}
	for _, why := range whys {
		messages = append(messages, "the grant's write of "+strings.Join(tried[why], ", ")+" would be refused: the API server refuses the dry run"+why)
	}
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
