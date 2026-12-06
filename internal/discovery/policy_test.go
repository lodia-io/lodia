// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.lodia.io/lodia/internal/discovery"
)

const policyName = "discovery-documents.lodia.io-lodia-discovery"

var created = time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

func policyAt(at time.Time) *admissionregistrationv1.ValidatingAdmissionPolicy {
	return &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: policyName, CreationTimestamp: metav1.NewTime(at)}}
}

func bindingAt(at time.Time, change ...func(*admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec)) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	b := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policyName, CreationTimestamp: metav1.NewTime(at)},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policyName,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	for _, c := range change {
		c(&b.Spec)
	}
	return b
}

func TestTheWritePolicyIsInPlaceOnlyAsABindingThatDeniesItUnnarrowed(t *testing.T) {
	for name, c := range map[string]struct {
		policy  *admissionregistrationv1.ValidatingAdmissionPolicy
		binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding
		want    string
	}{
		"in place": {policyAt(created), bindingAt(created), ""},
		"Deny beside Audit": {policyAt(created), bindingAt(created, func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
			s.ValidationActions = []admissionregistrationv1.ValidationAction{admissionregistrationv1.Audit, admissionregistrationv1.Deny}
		}), ""},
		"no policy":      {nil, bindingAt(created), "the ValidatingAdmissionPolicy does not exist"},
		"no binding":     {policyAt(created), nil, "its binding does not exist"},
		"neither":        {nil, nil, "the ValidatingAdmissionPolicy does not exist"},
		"another policy": {policyAt(created), bindingAt(created, func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) { s.PolicyName = "other" }), `its binding names the policy "other"`},
		"Warn alone":     {policyAt(created), bindingAt(created, actions(admissionregistrationv1.Warn)), "its binding does not Deny"},
		"Audit alone":    {policyAt(created), bindingAt(created, actions(admissionregistrationv1.Audit)), "its binding does not Deny"},
		"Warn and Audit": {policyAt(created), bindingAt(created, actions(admissionregistrationv1.Warn, admissionregistrationv1.Audit)), "its binding does not Deny"},
		"no action":      {policyAt(created), bindingAt(created, actions()), "its binding does not Deny"},
		"matchResources": {policyAt(created), bindingAt(created, func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
			s.MatchResources = &admissionregistrationv1.MatchResources{}
		}), "its binding narrows matchResources"},
		"a namespace label": {policyAt(created), bindingAt(created, narrowed), "its binding narrows matchResources"},
		"a paramRef": {policyAt(created), bindingAt(created, func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
			s.ParamRef = &admissionregistrationv1.ParamRef{Name: "p"}
		}), "its binding has a paramRef"},
	} {
		t.Run(name, func(t *testing.T) {
			if got := discovery.Unenforced(c.policy, c.binding); got != c.want {
				t.Fatalf("Unenforced = %q, want %q", got, c.want)
			}
			if got := discovery.Unchecked(c.policy, c.binding, created.Add(time.Hour)); got != c.want {
				t.Fatalf("Unchecked an hour later = %q, want %q", got, c.want)
			}
		})
	}
}

func actions(a ...admissionregistrationv1.ValidationAction) func(*admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
	return func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) { s.ValidationActions = a }
}

func narrowed(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
	s.MatchResources = &admissionregistrationv1.MatchResources{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"x": "y"}}}
}

func TestAnObjectCountsAsCheckedTheGraceAfterTheLaterOfThePolicyAndItsBinding(t *testing.T) {
	if discovery.PolicyGrace != 10*time.Second {
		t.Fatalf("the grace is %s, PKI's is 10s", discovery.PolicyGrace)
	}
	later := created.Add(time.Minute)
	for name, c := range map[string]struct {
		policy, binding time.Time
		object          time.Time
		checked         bool
	}{
		"before both":               {created, created, created.Add(-time.Second), false},
		"with both":                 {created, created, created, false},
		"a second inside the grace": {created, created, created.Add(9 * time.Second), false},
		"at the grace":              {created, created, created.Add(10 * time.Second), true},
		"past the grace":            {created, created, created.Add(time.Hour), true},
		"past the policy's grace, in the binding's":   {created, later, created.Add(time.Minute + 5*time.Second), false},
		"past the binding's grace, in the policy's":   {later, created, created.Add(time.Minute + 5*time.Second), false},
		"past the policy's grace, before the binding": {created, later, created.Add(30 * time.Second), false},
		"past both graces":                            {created, later, later.Add(10 * time.Second), true},
		"past both graces, the policy later":          {later, created, later.Add(10 * time.Second), true},
	} {
		t.Run(name, func(t *testing.T) {
			policy, binding := policyAt(c.policy), bindingAt(c.binding)
			why := discovery.Unchecked(policy, binding, c.object)
			if checked := why == ""; checked != c.checked {
				t.Fatalf("Unchecked = %q, want checked %t", why, c.checked)
			}
			if !c.checked && why != "created less than 10s after the ValidatingAdmissionPolicy and its binding" {
				t.Fatalf("Unchecked = %q", why)
			}
			if from := discovery.EnforcedFrom(policy, binding); !from.Equal(laterOf(c.policy, c.binding).Add(10 * time.Second)) {
				t.Fatalf("EnforcedFrom = %s", from)
			}
		})
	}
}

func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func TestAnUnenforcedPolicyChecksNothingWhateverTheAge(t *testing.T) {
	for name, binding := range map[string]*admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		"narrowed":    bindingAt(created, narrowed),
		"not denying": bindingAt(created, actions(admissionregistrationv1.Warn)),
		"with a param": bindingAt(created, func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
			s.ParamRef = &admissionregistrationv1.ParamRef{Name: "p"}
		}),
		"missing": nil,
	} {
		t.Run(name, func(t *testing.T) {
			if why := discovery.Unchecked(policyAt(created), binding, created.Add(24*time.Hour)); why == "" {
				t.Fatal("an object a day later counts as checked")
			}
		})
	}
	if why := discovery.Unchecked(nil, bindingAt(created), created.Add(24*time.Hour)); why == "" {
		t.Fatal("an object counts as checked without the policy")
	}
}
