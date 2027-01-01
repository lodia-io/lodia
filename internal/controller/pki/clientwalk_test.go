// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

const walkCAs = 6

type caNumbers uint8

func (s caNumbers) has(ca int8) bool { return ca > 0 && s&(1<<ca) != 0 }

type numberedLeaf [maxLinks + 1]int8

type numberedCA struct {
	Own      int8
	Links    [maxLinks]int8
	Replaced caNumbers
}

func (c numberedCA) leaf() numberedLeaf {
	l := numberedLeaf{c.Own}
	copy(l[1:], c.Links[:])
	return l
}

func (c numberedCA) trusted() caNumbers {
	if c.Own == 0 {
		return c.Replaced
	}
	return c.Replaced | 1<<c.Own
}

type clientWalk struct {
	CA             numberedCA
	Bundle         caNumbers
	Kubeconfig     numberedLeaf
	API            [2]caNumbers
	Streams        [2]bool
	Client         numberedLeaf
	Asked, AskWord bool
	Wait, WaitWord bool
	Deleted        bool
	Old, Past      caNumbers
	Middle         numberedCA
	Astray, Behind bool
	ClockBehind    bool
	Bare           bool
	CAs, Left      int8
}

type clientStep = walkStep[clientWalk]

type walkCertificates struct {
	t        *testing.T
	base     time.Time
	cas      [walkCAs]*certs.Certificate
	leaves   [walkCAs]*certs.Certificate
	links    [walkCAs][walkCAs]*x509.Certificate
	accepted map[acceptance]bool
	runs     map[clientWalk]*clientStep
}

type acceptance struct {
	roots caNumbers
	leaf  numberedLeaf
}

func newWalkCertificates(t *testing.T) *walkCertificates {
	t.Helper()
	w := &walkCertificates{t: t, base: time.Now().Truncate(time.Second), accepted: map[acceptance]bool{}, runs: map[clientWalk]*clientStep{}}
	must := func(c *certs.Certificate, err error) *certs.Certificate {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	made := func(n int) time.Time { return w.base.Add(time.Duration(n)*time.Second - time.Hour) }
	for i := 1; i < walkCAs; i++ {
		w.cas[i] = must(certs.NewCA("client-ca@"+strconv.Itoa(i), made(i), 10*365*24*time.Hour))
		w.leaves[i] = must(w.cas[i].Issue(certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}, made(i), 365*24*time.Hour))
	}
	for i := 1; i < walkCAs; i++ {
		for by := 1; by < walkCAs; by++ {
			link, err := w.cas[by].Certify(w.cas[i].Cert)
			if err != nil {
				t.Fatal(err)
			}
			w.links[i][by] = link
		}
	}
	return w
}

func numberOf(name string) int8 {
	n, _ := strconv.Atoi(name[strings.Index(name, "@")+1:])
	return int8(n)
}

func (w *walkCertificates) roots(s caNumbers) set {
	var out set
	for i := int8(1); i < walkCAs; i++ {
		if s.has(i) {
			out = append(out, w.cas[i].Cert)
		}
	}
	return out
}

func (w *walkCertificates) chain(l numberedLeaf) []*x509.Certificate {
	var out []*x509.Certificate
	for i := 0; i < maxLinks && l[i+1] != 0; i++ {
		out = append(out, w.links[l[i]][l[i+1]])
	}
	return out
}

func (w *walkCertificates) shown(l numberedLeaf) *certs.Certificate {
	return &certs.Certificate{Cert: w.leaves[l[0]].Cert, Links: w.chain(l)}
}

func (w *walkCertificates) accepts(roots caNumbers, l numberedLeaf) bool {
	if l[0] == 0 {
		return false
	}
	key := acceptance{roots, l}
	if _, ok := w.accepted[key]; !ok {
		w.accepted[key] = slices.ContainsFunc(w.roots(roots), func(root *x509.Certificate) bool {
			return certs.Verify(w.leaves[l[0]].Cert, root, w.base, w.chain(l)...) == nil
		})
	}
	return w.accepted[key]
}

func numberedCAOf(a authority) numberedCA {
	var out numberedCA
	if a.own != nil {
		out.Own = numberOf(a.own.Cert.Subject.CommonName)
		for i, link := range a.own.Links {
			out.Links[i] = numberOf(link.Issuer.CommonName)
		}
	}
	for _, c := range a.replaced {
		out.Replaced |= 1 << numberOf(c.Subject.CommonName)
	}
	return out
}

func (w *walkCertificates) record(ca numberedCA) record {
	rec := record{authority: authority{replaced: w.roots(ca.Replaced)}}
	if ca.Own != 0 {
		own := w.cas[ca.Own]
		rec.own = &certs.Certificate{Cert: own.Cert, Key: own.Key, Links: w.chain(ca.leaf())}
	}
	return rec
}

func (s clientWalk) taken() bool { return s.API == [2]caNumbers{s.Bundle, s.Bundle} }

func (s clientWalk) shown() bool {
	return s.CA.Own != 0 && s.Kubeconfig[0] == s.CA.Own && s.Client == s.Kubeconfig
}

func (s clientWalk) next() clientWalk {
	s.Asked, s.AskWord = s.Wait, s.WaitWord
	s.Wait, s.WaitWord, s.Deleted, s.Old = false, false, false, 0
	return s
}

func (s clientWalk) asks(lost bool) clientWalk {
	switch {
	case !lost || s.Old == 0:
		return s
	case s.Deleted:
		return s.next()
	}
	s.AskWord, s.Wait, s.WaitWord, s.Old = s.AskWord || s.WaitWord, false, false, 0
	return s
}

func (w *walkCertificates) counted(s clientWalk) record {
	return w.record(s.CA).beside(w.roots(s.Bundle))
}

func (w *walkCertificates) run(s clientWalk) *clientStep {
	if step, ok := w.runs[s]; ok {
		return step
	}
	step := w.write(s)
	w.runs[s] = step
	return step
}

func (w *walkCertificates) write(s clientWalk) *clientStep {
	told, rec := w.roots(s.Bundle), w.record(s.CA)
	lost := w.counted(s).own == nil
	var q *wish
	if asks := s.asks(lost); asks.Asked && asks.Old == 0 {
		q = &wish{replace: asks.AskWord}
	} else if asks.Wait {
		q = &wish{replace: asks.WaitWord}
	}
	if s.Bare {
		q = nil
	}
	next, err := rec.clientStep(told, q, clientFacts{open: s.Asked && s.Old != 0 && !s.Deleted && !lost, shown: s.shown() && !s.ClockBehind}, func(there set) (*certs.Certificate, error) {
		if there.youngerThan(w.cas[s.CAs+1].Cert) || there.has(w.cas[s.CAs+1].Cert) {
			return nil, fmt.Errorf("CA %d is no younger than those there", s.CAs+1)
		}
		return w.cas[s.CAs+1], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	ca := numberedCAOf(next.authority)
	if ca.Own == s.CAs+1 {
		if lost && !q.replace {
			w.t.Fatalf("what is lost is replaced, and no object says Replace: %+v", s)
		}
		t := s
		var before caNumbers
		if s.Old != 0 {
			before = s.Old
			if t = s.asks(lost); !lost {
				t = s.next()
			}
		}
		t.Astray = s.Astray || lost && s.Bundle == 0
		t.CAs++
		t.CA, t.Middle = ca, ca
		t.Old = before | ca.Replaced | 1
		return &clientStep{fmt.Sprintf("write the client CA %+v", ca), t}
	}
	if ca.Own == 0 {
		return nil
	}
	if ca != s.CA {
		t := s
		t.CA = ca
		return &clientStep{fmt.Sprintf("write the client CA's record: %+v", ca), t}
	}
	if bundle := s.CA.trusted(); bundle != s.Bundle && !s.Bare {
		t := s
		t.Bundle = bundle
		if s.Bundle&^bundle != 0 || s.Bundle == 0 {
			t.Streams = [2]bool{true, true}
		}
		return &clientStep{fmt.Sprintf("write the bundle: CAs %b", bundle), t}
	}
	if (s.Kubeconfig == (numberedLeaf{}) || !next.stays(w.shown(s.Kubeconfig), told, s.taken() && !s.ClockBehind, w.base)) && s.Kubeconfig != s.CA.leaf() {
		t := s
		t.Kubeconfig = s.CA.leaf()
		t.Astray = s.Astray || !next.signs(told, s.taken(), w.base)
		return &clientStep{fmt.Sprintf("write the kubeconfigs of %v", t.Kubeconfig), t}
	}
	return nil
}

func (s clientWalk) over() bool {
	return s.Asked && s.Old != 0 && s.CA.Own != 0 && s.CA.Replaced == 0 && s.Bundle == s.CA.trusted() && s.taken() && s.Streams == [2]bool{}
}

func (w *walkCertificates) steps(s clientWalk) []clientStep {
	var out []clientStep
	add := func(what string, change func(*clientWalk)) {
		t := s
		change(&t)
		out = append(out, clientStep{what, t})
	}
	written := w.run(s)
	if written != nil {
		out = append(out, *written)
	}
	if s.ClockBehind {
		add("the operator's clock comes to the time of the others", func(t *clientWalk) { t.ClockBehind = false })
	}
	if s.over() && written == nil {
		add("the rotation is over", func(t *clientWalk) {
			t.Past |= s.Old &^ 1
			*t = t.next()
		})
	}
	for i := range s.API {
		if s.API[i] != s.Bundle && s.Bundle != 0 {
			add(fmt.Sprintf("API server %d takes the bundle", i), func(t *clientWalk) { t.API[i] = s.Bundle })
		}
		if s.Streams[i] && s.API[i] == s.Bundle {
			add(fmt.Sprintf("API server %d restarts", i), func(t *clientWalk) { t.Streams[i] = false })
		}
	}
	if s.Kubeconfig != (numberedLeaf{}) && s.Client != s.Kubeconfig {
		add("the clients take their kubeconfigs", func(t *clientWalk) { t.Client = s.Kubeconfig })
	}
	return w.settled(out)
}

func (w *walkCertificates) events(s clientWalk, kinds string) []clientStep {
	if s.Left == 0 {
		return nil
	}
	var out []clientStep
	add := func(kind, what string, change func(*clientWalk)) {
		if strings.Contains(kinds, kind) {
			t := s
			t.Left--
			change(&t)
			out = append(out, clientStep{"* " + what, t})
		}
	}
	lost := w.counted(s).own == nil
	switch {
	case !s.Asked:
		add("k", "A ROTATION", func(t *clientWalk) { t.Asked = true })
	case s.Old != 0 && lost && !s.Wait:
		add("n", "ANOTHER OBJECT, that says Replace", func(t *clientWalk) { t.Wait, t.WaitWord = true, true })
	case s.Old != 0:
		if !s.Wait {
			add("n", "ANOTHER OBJECT", func(t *clientWalk) { t.Wait = true })
		}
		if !s.Deleted {
			add("e", "ANOTHER OBJECT, AND THE ONE BEFORE IT IS DELETED", func(t *clientWalk) { t.Wait, t.Deleted = true, true })
		}
	}
	switch {
	case s.Asked && (s.Old == 0 || lost && !s.Deleted) && !s.AskWord:
		add("w", "THE OBJECT SAYS REPLACE", func(t *clientWalk) { t.AskWord = true })
	case s.Wait && !s.WaitWord:
		add("w", "THE ONE THAT WAITS SAYS REPLACE", func(t *clientWalk) { t.WaitWord = true })
	}
	if !s.ClockBehind {
		add("t", "AN OPERATOR WHOSE CLOCK IS BEHIND TAKES OVER", func(t *clientWalk) { t.ClockBehind = true })
	}
	if s.CA.Own != 0 {
		add("c", "THE CA'S SECRET is lost", func(t *clientWalk) { t.CA = numberedCA{} })
	} else {
		add("o", "THE FIRST COPY of the CA's Secret comes back", func(t *clientWalk) { *t = t.asks(true); t.CA = numberedCA{Own: 1} })
		if s.Middle.Own != 0 {
			add("m", "THE COPY FROM THE MIDDLE of the last rotation comes back", func(t *clientWalk) { t.CA = s.Middle })
		}
	}
	if s.Bundle != 0 {
		add("b", "THE BUNDLE is lost", func(t *clientWalk) { t.Bundle = 0 })
		add("s", "THE BUNDLE is lost, and the kubelet signer with it", func(t *clientWalk) { t.Bundle, t.Bare = 0, true })
	} else {
		add("x", "THE BUNDLE comes back from API server 0, which runs", func(t *clientWalk) { t.Bundle, t.Bare = s.API[0], false })
	}
	if s.Bare {
		add("g", "A ROTATION OF THE SIGNER with 0 says Replace", func(t *clientWalk) { t.Bare = false })
	}
	if s.Bundle != 1<<1 {
		add("p", "THE FIRST COPY of the bundle is put over it", func(t *clientWalk) { t.Bundle, t.Behind = 1<<1, true })
	}
	if s.Kubeconfig != (numberedLeaf{}) {
		add("f", "THE KUBECONFIGS are lost", func(t *clientWalk) { t.Kubeconfig = numberedLeaf{} })
	}
	return w.settled(out)
}

func (w *walkCertificates) broken(s clientWalk, blind bool) string {
	for i, a := range s.API {
		if back := a & s.Past; back != 0 && !blind {
			return fmt.Sprintf("API server %d trusts CAs %b again, which a finished rotation has taken away", i, back)
		}
		if s.Behind {
			continue
		}
		if !w.accepts(a, s.Client) && !s.Astray {
			return fmt.Sprintf("API server %d with CAs %b refuses Lodia with %v", i, a, s.Client)
		}
		if s.over() && a&s.Old != 0 {
			return fmt.Sprintf("over, and API server %d still trusts CAs %b", i, a&s.Old)
		}
	}
	return ""
}

func (w *walkCertificates) settled(steps []clientStep) []clientStep {
	for i := range steps {
		s := &steps[i].to
		astray := false
		for _, roots := range []caNumbers{s.CA.trusted(), s.API[0], s.API[1]} {
			astray = astray || !w.accepts(roots, s.Client) || s.Kubeconfig != (numberedLeaf{}) && !w.accepts(roots, s.Kubeconfig)
		}
		s.Astray = s.Astray && astray
	}
	return steps
}

func (w *walkCertificates) rest(s clientWalk, blind bool) string {
	if s.Behind && s.CA.Own != 0 {
		healed := s
		healed.Behind = false
		if why := w.broken(healed, blind); why != "" {
			return "at rest, " + why
		}
	}
	lost := w.counted(s).own == nil
	asks := s.asks(lost)
	says := asks.WaitWord || asks.Old == 0 && asks.AskWord
	switch {
	case s.Bare && s.Bundle == 0:
		return ""
	case lost && says:
		return "at rest, though an object says Replace"
	case !lost && s.Kubeconfig != (numberedLeaf{}) && (!w.accepts(s.API[0], s.Client) || !w.accepts(s.API[1], s.Client)):
		return "at rest, a running API server refuses Lodia"
	case s.Astray && !lost:
		return "at rest, Lodia is refused"
	case lost && s.CA.Own != 0 && s.CA.Own == s.CAs:
		return "at rest, the newest CA counts as an old copy"
	case lost, s.CA.Replaced == 0 && !s.Asked:
		return ""
	}
	return fmt.Sprintf("stuck: %+v", s)
}

func TestNoOrderOfEventsHasTheClientCARefuseWhoIsToBeLetIn(t *testing.T) {
	t.Parallel()
	w := newWalkCertificates(t)
	for _, c := range []struct {
		name, kinds string
		events      int8
	}{
		{"one rotation", "k", 1},
		{"rotations, and what is lost", "knecbxfw", 4},
		{"the kubelet signer lost with the bundle", "kncsxgfw", 4},
		{"old copies, with the bundle there", "knecomfw", 4},
		{"an old copy of the bundle", "knecfp", 3},
		{"an operator whose clock is behind", "knet", 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			begin := clientWalk{CA: numberedCA{Own: 1}, Bundle: 1 << 1, Kubeconfig: numberedLeaf{1}, API: [2]caNumbers{1 << 1, 1 << 1}, Client: numberedLeaf{1}, CAs: 1, Left: c.events}
			blind := strings.ContainsAny(c.kinds, "bp")
			w.t = t
			walk(t, begin, walkSpace[clientWalk]{
				steps:  w.steps,
				events: func(s clientWalk) []clientStep { return w.events(s, c.kinds) },
				broken: func(s clientWalk) string { return w.broken(s, blind) },
				rest:   func(s clientWalk) string { return w.rest(s, blind) },
				cut: func(s clientWalk) bool {
					return s.CAs >= walkCAs-1 && (s.Asked && (s.Old == 0 || s.CA.Own == 0) || s.Wait)
				},
			})
		})
	}
}
