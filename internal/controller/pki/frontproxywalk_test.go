// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"fmt"
	"strings"
	"testing"

	"go.lodia.io/lodia/internal/certs"
)

type proxyingAPIServer struct {
	Trust caNumbers
	Pair  numberedLeaf
	Stale bool
}

type frontProxyWalk struct {
	CA, Middle     numberedCA
	Bundle         caNumbers
	Pair           numberedLeaf
	API            [2]proxyingAPIServer
	Copy           caNumbers
	Followed       bool
	Asked, AskWord bool
	Wait, WaitWord bool
	Deleted        bool
	Old, Past      caNumbers
	Astray         bool
	ClockBehind    bool
	CAs, Left      int8
}

type frontProxyStep = walkStep[frontProxyWalk]

type frontProxyWalker struct {
	*walkCertificates
	runs map[frontProxyWalk]*frontProxyStep
}

func (s frontProxyWalk) stale() bool { return s.API[0].Stale || s.API[1].Stale }

func (s frontProxyWalk) next() frontProxyWalk {
	s.Asked, s.AskWord = s.Wait, s.WaitWord
	s.Wait, s.WaitWord, s.Deleted, s.Old = false, false, false, 0
	return s
}

func (s frontProxyWalk) asks(lost bool) frontProxyWalk {
	switch {
	case !lost || s.Old == 0:
		return s
	case s.Deleted:
		return s.next()
	}
	s.AskWord, s.Wait, s.WaitWord, s.Old = s.AskWord || s.WaitWord, false, false, 0
	return s
}

func (s frontProxyWalk) over() bool {
	return s.Asked && s.Old != 0 && s.CA.Own != 0 && s.CA.Replaced == 0 && s.Bundle == s.CA.trusted() && !s.stale() && s.Followed
}

func (w *frontProxyWalker) counted(s frontProxyWalk) record {
	return w.record(s.CA).counted(w.roots(s.Bundle), false)
}

func (w *frontProxyWalker) run(s frontProxyWalk) *frontProxyStep {
	step, ok := w.runs[s]
	if !ok {
		step = w.write(s)
		w.runs[s] = step
	}
	return step
}

func (w *frontProxyWalker) write(s frontProxyWalk) *frontProxyStep {
	t := s
	told, rec := w.roots(s.Bundle), w.counted(s)
	lost := rec.own == nil
	var q *wish
	if asks := s.asks(lost); asks.Asked && asks.Old == 0 {
		q = &wish{replace: asks.AskWord}
	} else if asks.Wait {
		q = &wish{replace: asks.WaitWord}
	}
	shown := s.Pair[0] != 0 && s.Pair[0] == s.CA.Own && s.API[0].Pair == s.Pair && s.API[1].Pair == s.Pair && !s.ClockBehind
	next, err := rec.step(told, q, s.Asked && s.Old != 0 && !s.Deleted && !lost, shown, func(there set) (*certs.Certificate, error) {
		if there.youngerThan(w.cas[s.CAs+1].Cert) || there.has(w.cas[s.CAs+1].Cert) {
			return nil, fmt.Errorf("CA %d is no younger than those there", s.CAs+1)
		}
		return w.cas[s.CAs+1], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	switch ca := numberedCAOf(next.authority); {
	case ca.Own == s.CAs+1:
		if lost && !q.replace {
			w.t.Fatalf("what is lost is replaced, and no object says Replace: %+v", s)
		}
		var before caNumbers
		if s.Old != 0 {
			before = s.Old
			if t = s.asks(lost); !lost {
				t = s.next()
			}
		}
		t.CA, t.Middle, t.Old = ca, ca, before|ca.Replaced|1
		t.CAs++
		t.Astray = s.Astray || lost && s.Bundle == 0
		return &frontProxyStep{fmt.Sprintf("write the CA %+v", ca), t}
	case ca.Own == 0:
		return nil
	case ca != s.CA:
		t.CA = ca
		return &frontProxyStep{fmt.Sprintf("write the CA's record: %+v", ca), t}
	}
	if trusted := s.CA.trusted(); trusted != s.Bundle {
		t.Bundle = trusted
		if next.restarts(told, w.base) {
			t.Followed = false
			for i := range t.API {
				t.API[i].Stale = true
			}
		}
		return &frontProxyStep{fmt.Sprintf("write the bundle %b, and a restart: %t", trusted, t.stale()), t}
	}
	if s.Pair[0] == s.CA.Own || s.Pair[0] != 0 && next.stays(w.shown(s.Pair), told, s.Followed && !s.ClockBehind, w.base) {
		return nil
	}
	t.Pair = s.CA.leaf()
	t.Astray = s.Astray || !next.signs(told, s.Followed, w.base)
	return &frontProxyStep{fmt.Sprintf("write the pair %v", t.Pair), t}
}

func (w *frontProxyWalker) steps(s frontProxyWalk) []frontProxyStep {
	var out []frontProxyStep
	add := func(what string, change func(*frontProxyWalk)) {
		t := s
		if change(&t); t != s {
			out = append(out, frontProxyStep{what, t})
		}
	}
	written := w.run(s)
	if written != nil {
		out = append(out, *written)
	}
	add("the operator's clock comes to the time of the others", func(t *frontProxyWalk) { t.ClockBehind = false })
	if written == nil && s.over() {
		add("the rotation is over", func(t *frontProxyWalk) {
			t.Past |= s.Old &^ 1
			*t = t.next()
		})
	}
	for i := range s.API {
		if s.Bundle != 0 {
			add(fmt.Sprintf("API server %d takes the bundle, and adds it to the tenant's copy", i), func(t *frontProxyWalk) {
				t.API[i].Trust, t.Copy = s.Bundle, s.Copy|s.Bundle
			})
		}
		if s.Pair[0] != 0 {
			add(fmt.Sprintf("API server %d takes the pair", i), func(t *frontProxyWalk) { t.API[i].Pair = s.Pair })
		}
		if s.API[i].Stale && s.Bundle != 0 && s.Pair[0] != 0 {
			add(fmt.Sprintf("API server %d restarts, with the pair that its kubelet had", i), func(t *frontProxyWalk) {
				t.API[i], t.Copy = proxyingAPIServer{Trust: s.Bundle, Pair: s.API[i].Pair}, s.Copy|s.Bundle
			})
		}
	}
	if !s.stale() && s.Bundle != 0 {
		add("Tenant writes the tenant's copy", func(t *frontProxyWalk) { t.Copy, t.Followed = s.Bundle, true })
	}
	return w.settled(out)
}

func (w *frontProxyWalker) events(s frontProxyWalk, kinds string) []frontProxyStep {
	if s.Left == 0 {
		return nil
	}
	var out []frontProxyStep
	add := func(kind, what string, change func(*frontProxyWalk)) {
		if strings.Contains(kinds, kind) {
			t := s
			t.Left--
			change(&t)
			out = append(out, frontProxyStep{"* " + what, t})
		}
	}
	lost := w.counted(s).own == nil
	switch {
	case !s.Asked:
		add("k", "A ROTATION", func(t *frontProxyWalk) { t.Asked = true })
	case s.Old != 0 && lost && !s.Wait:
		add("n", "ANOTHER OBJECT, that says Replace", func(t *frontProxyWalk) { t.Wait, t.WaitWord = true, true })
	case s.Old != 0 && !s.Wait:
		add("n", "ANOTHER OBJECT", func(t *frontProxyWalk) { t.Wait = true })
	}
	switch {
	case s.Asked && s.Old != 0 && !s.Deleted && !lost:
		add("e", "THE OBJECT UNDER WAY IS DELETED", func(t *frontProxyWalk) { t.Deleted = true })
	case s.Asked && (s.Old == 0 || lost && !s.Deleted) && !s.AskWord:
		add("w", "THE OBJECT SAYS REPLACE", func(t *frontProxyWalk) { t.AskWord = true })
	}
	if s.Wait && !s.WaitWord {
		add("w", "THE ONE THAT WAITS SAYS REPLACE", func(t *frontProxyWalk) { t.WaitWord = true })
	}
	if !s.ClockBehind {
		add("t", "AN OPERATOR WHOSE CLOCK IS BEHIND TAKES OVER", func(t *frontProxyWalk) { t.ClockBehind = true })
	}
	if s.CA.Own != 0 {
		add("c", "THE CA'S SECRET is lost", func(t *frontProxyWalk) { t.CA = numberedCA{} })
	} else {
		add("o", "THE FIRST COPY of the CA's Secret comes back", func(t *frontProxyWalk) { *t = t.asks(true); t.CA = numberedCA{Own: 1} })
		if s.Middle.Own != 0 {
			add("m", "THE COPY FROM THE MIDDLE of the last rotation comes back", func(t *frontProxyWalk) { t.CA = s.Middle })
		}
	}
	if s.Bundle != 0 {
		add("b", "THE BUNDLE is lost", func(t *frontProxyWalk) { t.Bundle = 0 })
	}
	if s.Pair[0] != 0 {
		add("f", "THE PAIR is lost", func(t *frontProxyWalk) { t.Pair = numberedLeaf{} })
	}
	return w.settled(out)
}

func (w *frontProxyWalker) settled(steps []frontProxyStep) []frontProxyStep {
	for i := range steps {
		s := &steps[i].to
		astray := s.Pair[0] != 0 && (!w.accepts(s.CA.trusted(), s.Pair) || !w.accepts(s.Copy, s.Pair))
		for _, a := range s.API {
			astray = astray || !w.accepts(s.CA.trusted(), a.Pair) || !w.accepts(s.Copy, a.Pair)
		}
		s.Astray = s.Astray && astray
	}
	return steps
}

func (w *frontProxyWalker) broken(s frontProxyWalk, blind bool) string {
	for i, a := range s.API {
		if !s.Astray && !w.accepts(s.Copy, a.Pair) {
			return fmt.Sprintf("an extension API server with CAs %b refuses API server %d with %v", s.Copy, i, a.Pair)
		}
	}
	switch {
	case s.Followed && !s.stale() && s.Copy&s.Past != 0 && !blind:
		return fmt.Sprintf("the tenant's copy has CAs %b again, which a finished rotation has taken away", s.Copy&s.Past)
	case s.over() && s.Copy&s.Old != 0:
		return fmt.Sprintf("over, and the tenant's copy still has CAs %b", s.Copy&s.Old)
	}
	return ""
}

func (w *frontProxyWalker) rest(s frontProxyWalk) string {
	lost := w.counted(s).own == nil
	asks := s.asks(lost)
	says := asks.WaitWord || asks.Old == 0 && asks.AskWord
	switch {
	case lost && says:
		return "at rest, though an object says Replace"
	case lost && s.CA.Own != 0 && s.CA.Own == s.CAs:
		return "at rest, the newest CA counts as an old copy"
	case lost:
		return ""
	case s.Astray:
		return "at rest, the API servers are refused"
	case s.CA.Replaced == 0 && !s.Asked:
		return ""
	}
	return fmt.Sprintf("stuck: %+v", s)
}

func TestNoOrderOfEventsHasAnExtensionAPIServerRefuseAnAPIServer(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, kinds string
		events      int8
	}{
		{"one rotation", "k", 1},
		{"rotations, and what is lost", "knecbfw", 4},
		{"old copies, with the bundle there", "knecomfw", 4},
		{"an operator whose clock is behind", "knect", 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := &frontProxyWalker{walkCertificates: newWalkCertificates(t), runs: map[frontProxyWalk]*frontProxyStep{}}
			first := proxyingAPIServer{Trust: 1 << 1, Pair: numberedLeaf{1}}
			begin := frontProxyWalk{CA: numberedCA{Own: 1}, Bundle: 1 << 1, Pair: first.Pair, API: [2]proxyingAPIServer{first, first}, Copy: 1 << 1, Followed: true, CAs: 1, Left: c.events}
			walk(t, begin, walkSpace[frontProxyWalk]{
				steps:  w.steps,
				events: func(s frontProxyWalk) []frontProxyStep { return w.events(s, c.kinds) },
				broken: func(s frontProxyWalk) string { return w.broken(s, strings.Contains(c.kinds, "b")) },
				rest:   w.rest,
				cut: func(s frontProxyWalk) bool {
					return s.CAs >= walkCAs-1 && (s.Asked && (s.Old == 0 || s.CA.Own == 0) || s.Wait)
				},
			})
		})
	}
}
