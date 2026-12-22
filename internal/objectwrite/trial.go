// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/statuswrite"
)

const inTheLog = "; the reason is in Lodia's log"

// Trial is what a held pass learns by dry run of the writes that its grant would send
// (docs/decisions/held-writes-by-dry-run.md).
type Trial struct {
	refused []refusal
	// untried are objects without a verdict, since one of webhooks takes no dry run.
	untried, webhooks []string
	// Refusals are for the log.
	Refusals error
}

type refusal struct{ name, why string }

// Try sends by dry run what the grant would send, but for what the pass has just created or could not write.
// It comes after the last write of the pass: a webhook that hangs takes its time again on every one, since no dry run is remembered.
// Its error is a dry run that got no answer.
func (p *Pass) Try(ctx context.Context, tried *Trial, objects ...Object) error {
	for _, o := range objects {
		id, granted := objectOf(o.Render), o.Render
		if o.Grant != nil {
			granted = o.Grant
		}
		if p.settled[id] || p.made[id] && o.Grant == nil || slices.ContainsFunc(files(granted), func(file object) bool { return p.unwritten[file] }) {
			continue
		}
		sent, err := content(granted)
		if err != nil {
			return err
		}
		// A dry run writes nothing, so it needs no lock, and the pass's own request to etcd-druid has moved the version of the Etcd.
		sent.SetResourceVersion("")
		found := p.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(sent), client.FieldOwner(p.Manager), client.ForceOwnership, client.DryRunAll)
		denied, err := tried.answer(o, granted, found)
		if err != nil {
			return err
		}
		if denied {
			p.unwritten[id] = true
		}
	}
	return nil
}

// answer says whether err is a refusal, and returns one that is no answer.
func (t *Trial) answer(o Object, granted client.Object, err error) (bool, error) {
	name := cmp.Or(o.Named, kindAndName(granted))
	webhook := apistatus.DryRunUnsupported(err)
	switch {
	case err == nil:
		return false, nil
	case webhook != "":
		t.untried = append(t.untried, name)
		if !slices.Contains(t.webhooks, webhook) {
			t.webhooks = append(t.webhooks, webhook)
		}
		return false, nil
	case !refused(err):
		return false, fmt.Errorf("apply %s by dry run: %w", name, err)
	}
	t.Refusals = errors.Join(t.Refusals, fmt.Errorf("apply %s by dry run: %w", name, err))
	why := inTheLog
	var whyErr error
	if o.Explain != nil {
		why, whyErr = o.Explain(err)
	}
	t.refused = append(t.refused, refusal{name, why})
	return true, whyErr
}

func (t *Trial) Refused() bool { return t != nil && len(t.refused) > 0 }

// Silent says that the trial adds nothing to a condition.
func (t *Trial) Silent() bool { return t == nil || len(t.refused) == 0 && len(t.untried) == 0 }

// On is c with what the trial found at its end.
func (t *Trial) On(c metav1.Condition) metav1.Condition {
	if t.Silent() {
		return c
	}
	names := map[string][]string{}
	var whys, refused []string
	for _, r := range t.refused {
		if len(names[r.why]) == 0 {
			whys = append(whys, r.why)
		}
		names[r.why] = append(names[r.why], r.name)
	}
	for _, why := range whys {
		refused = append(refused, "the grant's write of "+strings.Join(names[why], ", ")+" would be refused: the API server refuses the dry run"+why)
	}
	var untried string
	if len(t.untried) > 0 {
		answers := make([]string, 0, len(t.webhooks))
		for _, w := range t.webhooks {
			answers = append(answers, apistatus.Unsupported(w))
		}
		untried = "the grant's write of " + strings.Join(t.untried, ", ") + " cannot be tried: " + strings.Join(answers, ", ")
	}
	return statuswrite.Tried(c, strings.Join(refused, "; "), untried)
}
