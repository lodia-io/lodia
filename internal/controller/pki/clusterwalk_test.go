// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

type clusterWalk struct {
	CA                    numberedCA
	Asked, Wait, Deleted  bool
	Word, WaitWord        bool
	Old                   caNumbers
	Since, Quarter, Grace bool
	Bundle, Conf, Info    caNumbers
	Leaves, Shown         [2]numberedLeaf
	Ended                 [2]bool
	Nodes                 [2]caNumbers
	Safe, Out, Healed     [2]bool
	Joining               bool
	Past                  caNumbers
	Middle                numberedCA
	MiddleSince           bool
	CAs, Left             int8
}

type clusterStep = walkStep[clusterWalk]

type clusterWalker struct {
	*walkCertificates
	ended [walkCAs]*certs.Certificate
	runs  map[clusterWalk]*clusterStep
	links map[clusterWalk]bool
}

func newClusterWalker(t *testing.T) *clusterWalker {
	t.Helper()
	w := &clusterWalker{walkCertificates: newWalkCertificates(t), runs: map[clusterWalk]*clusterStep{}, links: map[clusterWalk]bool{}}
	for i := 1; i < walkCAs; i++ {
		ended, err := w.cas[i].Issue(certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}, w.base.Add(-time.Hour), 30*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		w.ended[i] = ended
	}
	return w
}

func (w *clusterWalker) told(s clusterWalk) set {
	if s.Bundle == 0 {
		return w.roots(s.Conf)
	}
	return w.roots(s.Bundle)
}

func (w *clusterWalker) now(s clusterWalk) time.Time {
	switch {
	case s.Grace:
		return w.base.Add(2 * time.Hour)
	case s.Quarter:
		return w.base.Add(20 * time.Minute)
	}
	return w.base
}

func (w *clusterWalker) record(s clusterWalk) record {
	rec := record{authority: authority{replaced: w.roots(s.CA.Replaced)}}
	if s.CA.Own != 0 {
		own := w.cas[s.CA.Own]
		rec.own = &certs.Certificate{Cert: own.Cert, Key: own.Key, Links: w.chain(s.CA.leaf())}
	}
	if s.Since {
		rec.grace, rec.since = new(int64(3600)), w.base.Add(15*time.Minute)
	}
	return rec
}

func (w *clusterWalker) linked(s clusterWalk) bool {
	of := clusterWalk{CA: s.CA, Quarter: s.Quarter, Grace: s.Grace}
	linked, ok := w.links[of]
	if !ok {
		linked = w.record(of).signs(nil, false, w.now(of))
		w.links[of] = linked
	}
	return linked
}

func (w *clusterWalker) counted(s clusterWalk) record {
	return w.record(s).beside(w.told(s))
}

func (w *clusterWalker) lost(s clusterWalk) bool { return w.counted(s).own == nil }

func (w *clusterWalker) stored(s clusterWalk, i int) *x509.Certificate {
	switch by := s.Leaves[i][0]; {
	case by == 0:
		return nil
	case s.Ended[i]:
		return w.ended[by].Cert
	default:
		return w.leaves[by].Cert
	}
}

func (s clusterWalk) shown() bool {
	for i, leaf := range s.Leaves {
		if s.CA.Own == 0 || leaf[0] != s.CA.Own || s.Shown[i] != leaf || s.Ended[i] {
			return false
		}
	}
	return true
}

func (s clusterWalk) over() bool {
	return s.Asked && s.Old != 0 && s.CA.Own != 0 && s.CA.Replaced == 0 && s.Bundle == s.CA.trusted() && s.Info == s.Bundle
}

func (s clusterWalk) full() bool {
	return s.CAs >= walkCAs-1 && (s.Asked && (s.Old == 0 || s.CA.Own == 0) || s.Wait)
}

func (s clusterWalk) next() clusterWalk {
	s.Asked, s.Word, s.Wait, s.WaitWord, s.Deleted, s.Old = s.Wait, s.WaitWord, false, false, false, 0
	return s
}

func (s clusterWalk) asks(lost bool) clusterWalk {
	switch {
	case !lost || s.Old == 0:
		return s
	case s.Deleted:
		return s.next()
	}
	s.Word, s.Wait, s.WaitWord, s.Old = s.Word || s.WaitWord, false, false, 0
	return s
}

func (w *clusterWalker) run(s clusterWalk) *clusterStep {
	if step, ok := w.runs[s]; ok {
		return step
	}
	step := w.write(s)
	w.runs[s] = step
	return step
}

func (w *clusterWalker) write(s clusterWalk) *clusterStep {
	told, now, lost := w.told(s), w.now(s), w.lost(s)
	facts := clusterFacts{open: !lost && s.Asked && s.Old != 0 && !s.Deleted, taken: s.Bundle != 0 && s.Info == s.Bundle, shown: s.shown()}
	var q *wish
	if asks := s.asks(lost); asks.Asked && asks.Old == 0 {
		q = &wish{replace: asks.Word}
	} else if asks.Wait {
		q = &wish{replace: asks.WaitWord}
	}
	next, err := w.counted(s).clusterStep(told, q, facts, now, func(there set) (*certs.Certificate, error) {
		if there.youngerThan(w.cas[s.CAs+1].Cert) || there.has(w.cas[s.CAs+1].Cert) {
			return nil, fmt.Errorf("CA %d is no younger than those there", s.CAs+1)
		}
		return w.cas[s.CAs+1], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	t, ca := s, numberedCAOf(next.authority)
	t.CA = ca
	switch {
	case ca.Own == 0:
		return nil
	case ca.Own == s.CAs+1:
		if lost && !q.replace {
			w.t.Fatalf("what is lost is replaced, and no object says Replace: %+v", s)
		}
		if t = s.asks(lost); s.Old != 0 && !lost {
			t = s.next()
		}
		t.CAs++
		t.CA, t.Healed, t.Since, t.Quarter, t.Grace = ca, [2]bool{}, false, false, false
		t.Old, t.Middle, t.MiddleSince = s.Old|ca.Replaced|1, ca, false
		if len(told) == 0 {
			t.Out = [2]bool{true, true}
		}
		if !w.linked(t) {
			t.Safe = [2]bool{}
		}
		return &clusterStep{fmt.Sprintf("write CA %+v", ca), t}
	case next.since.IsZero() && s.Since:
		t.Since, t.Quarter, t.Grace = false, false, false
		if !w.linked(t) {
			t.Safe = [2]bool{}
		}
		return &clusterStep{fmt.Sprintf("write CA %+v without rotation-since", ca), t}
	case !next.since.IsZero() && !s.Since:
		t.Since, t.Quarter = true, next.since.Before(now.Add(15*time.Minute))
		t.MiddleSince = t.MiddleSince || ca == s.Middle
		return &clusterStep{fmt.Sprintf("write CA %+v with rotation-since, a quarter of an hour ahead: %t", ca, !t.Quarter), t}
	case ca != s.CA:
		return &clusterStep{fmt.Sprintf("write CA %+v", ca), t}
	case s.Bundle != ca.trusted():
		t.Bundle = ca.trusted()
		return &clusterStep{fmt.Sprintf("write the bundle %b", t.Bundle), t}
	}
	for i := range s.Leaves {
		if s.Leaves[i][0] == ca.Own && !s.Ended[i] {
			continue
		}
		if stored := w.stored(s, i); stored != nil && next.keeps(stored, told, "", now) {
			continue
		}
		t.Leaves[i], t.Ended[i] = ca.leaf(), false
		if s.Ended[i] {
			w.cut(&t)
		}
		return &clusterStep{fmt.Sprintf("write leaf %d of %v", i, ca.leaf()), t}
	}
	if s.Conf != ca.trusted() {
		t.Conf = ca.trusted()
		return &clusterStep{fmt.Sprintf("write the kubeconfigs with %b", t.Conf), t}
	}
	return nil
}

func (w *clusterWalker) cut(s *clusterWalk) {
	for n, trust := range s.Nodes {
		s.Out[n] = s.Out[n] || !s.Safe[n] && !w.accepts(trust, s.CA.leaf())
	}
}

func (w *clusterWalker) acceptsAll(trust caNumbers, leaves ...numberedLeaf) bool {
	return !slices.ContainsFunc(leaves, func(leaf numberedLeaf) bool { return leaf[0] != 0 && !w.accepts(trust, leaf) })
}

func (w *clusterWalker) letIn(steps []clusterStep) []clusterStep {
	for i := range steps {
		s := &steps[i].to
		for n, trust := range s.Nodes {
			if s.Out[n] && s.Healed[n] && w.acceptsAll(trust, slices.Concat(s.Leaves[:], s.Shown[:])...) {
				s.Out[n] = false
			}
		}
	}
	return steps
}

func (w *clusterWalker) steps(s clusterWalk) []clusterStep {
	var out []clusterStep
	add := func(what string, change func(*clusterWalk)) {
		t := s
		change(&t)
		out = append(out, clusterStep{what, t})
	}
	written := w.run(s)
	if written != nil {
		out = append(out, *written)
	}
	if s.over() && written == nil {
		add("the rotation is over", func(t *clusterWalk) { t.Past |= s.Old &^ 1; *t = t.next() })
	}
	if s.Bundle != 0 && s.Info != s.Bundle {
		add(fmt.Sprintf("the tenant takes the bundle %b", s.Bundle), func(t *clusterWalk) { t.Info = s.Bundle })
	}
	if s.Joining && w.acceptsAll(s.Nodes[0], s.Shown[:]...) {
		add(fmt.Sprintf("the Node of node 0 is made, after rotation-since: %t", s.Since && s.Quarter), func(t *clusterWalk) {
			t.Joining, t.Safe[0] = false, s.CA.Own != 0 && (w.linked(s) || s.Since && s.Quarter)
		})
	}
	if s.Since && !s.Quarter && (!s.Joining || s.Nodes[0].has(s.CA.Own)) {
		add("a quarter of an hour is over", func(t *clusterWalk) { t.Quarter = true })
	}
	if s.Since && s.Quarter && !s.Grace {
		add("the grace is over", func(t *clusterWalk) { t.Grace = true; w.cut(t) })
	}
	for i, leaf := range s.Leaves {
		if leaf[0] != 0 && s.Shown[i] != leaf {
			add(fmt.Sprintf("leaf %d is shown", i), func(t *clusterWalk) { t.Shown[i] = leaf })
		}
	}
	return w.letIn(out)
}

func (w *clusterWalker) events(s clusterWalk, kinds string) []clusterStep {
	if s.Left == 0 {
		return nil
	}
	var out []clusterStep
	add := func(kind, what string, change func(*clusterWalk)) {
		if strings.Contains(kinds, kind) {
			t := s
			t.Left--
			change(&t)
			out = append(out, clusterStep{"* " + what, t})
		}
	}
	switch {
	case !s.Asked:
		add("l", "A ROTATION", func(t *clusterWalk) { t.Asked = true })
	case s.Old != 0 && !s.Wait:
		add("n", "ANOTHER OBJECT", func(t *clusterWalk) { t.Wait = true })
		if w.lost(s) {
			add("n", "ANOTHER OBJECT, that says Replace", func(t *clusterWalk) { t.Wait, t.WaitWord = true, true })
		}
	}
	switch {
	case s.Asked && (s.Old == 0 || w.lost(s) && !s.Deleted) && !s.Word:
		add("w", "THE OBJECT SAYS REPLACE", func(t *clusterWalk) { t.Word = true })
	case s.Wait && !s.WaitWord:
		add("w", "THE ONE THAT WAITS SAYS REPLACE", func(t *clusterWalk) { t.WaitWord = true })
	}
	if s.Asked && s.Old != 0 && !s.Deleted && !w.lost(s) {
		add("d", "ANOTHER OBJECT, AND THE ONE BEFORE IT IS DELETED", func(t *clusterWalk) { t.Wait, t.Deleted = true, true })
	}
	if !s.Joining && s.Info != 0 {
		add("J", fmt.Sprintf("NODE 0 BEGINS TO JOIN with cluster-info %b", s.Info), func(t *clusterWalk) {
			t.Nodes[0], t.Safe[0], t.Healed[0], t.Joining = s.Info, false, false, true
			t.Out[0] = !w.acceptsAll(s.Info, slices.Concat(s.Leaves[:], s.Shown[:])...)
		})
	}
	if w.acceptsAll(s.Info, s.Shown[:]...) {
		add("j", fmt.Sprintf("NODE 0 JOINS with %b", s.Info), func(t *clusterWalk) {
			t.Nodes[0], t.Safe[0] = s.Info, s.Info.has(s.CA.Own) && (w.linked(s) || s.Since)
			t.Out[0] = !w.acceptsAll(s.Info, s.Leaves[:]...) || s.CA.Own != 0 && s.Info&s.CA.trusted() == 0 && !w.accepts(s.Info, s.CA.leaf())
		})
	}
	if s.CA.Own != 0 {
		add("c", "THE CA'S SECRET is lost", func(t *clusterWalk) {
			t.CA, t.Since, t.Quarter, t.Grace, t.Healed = numberedCA{}, false, false, false, [2]bool{}
		})
	} else {
		add("o", "THE FIRST COPY of the CA's Secret comes back", func(t *clusterWalk) {
			*t = t.asks(true)
			t.CA = numberedCA{Own: 1}
			for n, trust := range t.Nodes {
				t.Healed[n] = trust.has(1) && t.Bundle.has(1)
				t.Safe[n] = t.Safe[n] || t.Healed[n]
			}
		})
		if s.Middle.Own != 0 {
			add("m", "THE COPY FROM THE MIDDLE of the last rotation comes back", func(t *clusterWalk) {
				t.CA, t.Since = s.Middle, s.MiddleSince
				if !w.linked(*t) && (!t.Since || w.told(s).has(w.cas[t.CA.Own].Cert)) {
					t.Safe = [2]bool{}
				}
			})
		}
	}
	if s.Bundle != 0 {
		add("b", "THE BUNDLE is lost", func(t *clusterWalk) { t.Bundle = 0 })
	}
	if s.Conf != 0 {
		add("f", "THE KUBECONFIGS are lost", func(t *clusterWalk) { t.Conf = 0 })
	}
	for i := range s.Leaves {
		if s.Ended[i] {
			continue
		}
		add("i", fmt.Sprintf("LEAF %d is lost", i), func(t *clusterWalk) { t.Leaves[i], t.Ended[i] = numberedLeaf{}, true })
		if s.Leaves[i][0] != s.CA.Own {
			add("e", fmt.Sprintf("LEAF %d ENDS", i), func(t *clusterWalk) { t.Ended[i] = true })
		}
	}
	return w.letIn(out)
}

func (w *clusterWalker) waits(s clusterWalk) bool {
	if w.lost(s) {
		return false
	}
	steps := w.steps(s)
	return len(steps) == 1 && s.Since && !s.Grace && (steps[0].to.Quarter != s.Quarter || steps[0].to.Grace)
}

func (w *clusterWalker) broken(s clusterWalk) string {
	if s.full() {
		return ""
	}
	if s.Ended != [2]bool{} && !w.lost(s) && w.run(s) == nil {
		return fmt.Sprintf("a leaf has ended, %v, and nobody writes another", s.Ended)
	}
	for n, trust := range s.Nodes {
		for i, leaf := range s.Shown {
			switch {
			case w.accepts(trust, leaf):
			case s.Healed[n] && w.waits(s):
				return fmt.Sprintf("the key of CA %d is back, and node %d with %b still refuses leaf %d of %v until the grace is over", s.CA.Own, n, trust, i, leaf)
			case !s.Out[n]:
				return fmt.Sprintf("node %d with %b refuses leaf %d of %v", n, trust, i, leaf)
			}
		}
	}
	if w.linked(s) && s.Bundle != 0 && s.Bundle&s.Info == 0 {
		return fmt.Sprintf("kubeadm join with the hashes of the bundle %b refuses the cluster-info %b", s.Bundle, s.Info)
	}
	if back := (s.Bundle | s.Info) & s.Past; back != 0 {
		return fmt.Sprintf("CAs %b are handed out again, which a finished rotation has taken away", back)
	}
	return ""
}

func (w *clusterWalker) rest(s clusterWalk) string {
	lost := w.lost(s)
	asks := s.asks(lost)
	switch {
	case lost && (asks.WaitWord || asks.Old == 0 && asks.Word):
		return "at rest, though an object says Replace"
	case s.CA.Own == 0:
	case lost && s.CA.Own == s.CAs:
		return "at rest, the newest CA counts as an old copy"
	case lost, s.CA.Replaced == 0 && !s.Asked && s.Ended == [2]bool{}:
	default:
		return fmt.Sprintf("stuck: %+v", s)
	}
	return ""
}

func TestNoOrderOfEventsHasANodeRefuseTheClusterCAUnlessItsOwnerWasTold(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, kinds string
		events      int8
	}{
		{"one rotation", "l", 1},
		{"rotations, joins and what is lost", "lndwjcbfie", 4},
		{"a lost bundle", "lnwjcbie", 4},
		{"old copies", "lndwjcomie", 4},
		{"a join that is under way", "lndwcJ", 5},
		{"a copy from the middle that nobody is told any more", "lwcomj", 6},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newClusterWalker(t)
			leaf := numberedLeaf{1}
			begin := clusterWalk{
				CA: numberedCA{Own: 1}, Bundle: 1 << 1, Conf: 1 << 1, Info: 1 << 1, Leaves: [2]numberedLeaf{leaf, leaf}, Shown: [2]numberedLeaf{leaf, leaf},
				Nodes: [2]caNumbers{1 << 1, 1 << 1}, Safe: [2]bool{true, true}, CAs: 1, Left: c.events,
			}
			walk(t, begin, walkSpace[clusterWalk]{
				steps:  w.steps,
				events: func(s clusterWalk) []clusterStep { return w.events(s, c.kinds) },
				broken: w.broken,
				rest:   w.rest,
				cut:    clusterWalk.full,
			})
		})
	}
}
