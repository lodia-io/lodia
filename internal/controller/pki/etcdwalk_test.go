// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

const (
	walkGenerations = 6
	walkAPIServers  = 2
	stopped         = int8(-1)
)

type etcdWalkGeneration struct {
	Trust caNumbers
	Leaf  numberedLeaf
	Torn  bool
	Bare  bool
}

func (g etcdWalkGeneration) whole() bool { return !g.Torn && !g.Bare }

type etcdWalkAPIServer struct {
	Trust, File caNumbers
	Pair        numberedLeaf
	Stale       bool
}

type etcdWalkSaved struct {
	Made    bool
	Old     caNumbers
	Gens    [walkGenerations]etcdWalkGeneration
	N       int8
	Named   int8
	Members [3]int8
	Bundle  caNumbers
	Pair    numberedLeaf
	API     [walkAPIServers]etcdWalkAPIServer
}

type etcdWalk struct {
	CA          numberedCA
	Asked, Wait bool
	Under       bool
	Old, Past   caNumbers
	Middle      numberedCA
	Gens        [walkGenerations]etcdWalkGeneration
	N, Named    int8
	Lost        bool
	Forgotten   int8
	Members     [3]int8
	Size, Away  int8
	Deleted     bool
	Bundle      caNumbers
	Gone        caNumbers
	Pair        numberedLeaf
	API         [walkAPIServers]etcdWalkAPIServer
	Ended       int8
	ClockBehind int8
	CAs, Left   int8
	Saved       etcdWalkSaved
}

type etcdStep = walkStep[etcdWalk]

type etcdRunKey struct {
	CA                                     numberedCA
	Asked, First, Wait                     bool
	Gens                                   [walkGenerations]etcdWalkGeneration
	N, Named                               int8
	Startable, Runs, Alone, Paired, Behind bool
	Bundle                                 caNumbers
	Pair                                   numberedLeaf
	Ended, ClockBehind, CAs                int8
}

type etcdWrite struct {
	what       string
	record     bool
	ca         numberedCA
	bundle     caNumbers
	restarts   bool
	generation etcdWalkGeneration
	pair       numberedLeaf
}

type etcdWalker struct {
	*walkCertificates
	ended   [walkCAs]*certs.Certificate
	patient bool
	quiet   bool
	blind   bool
	person  bool
	runs    map[etcdRunKey]*etcdWrite
}

func newEtcdWalker(t *testing.T) *etcdWalker {
	t.Helper()
	w := &etcdWalker{walkCertificates: newWalkCertificates(t), runs: map[etcdRunKey]*etcdWrite{}}
	for i := 1; i < walkCAs; i++ {
		ended, err := w.cas[i].Issue(certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}, w.base.Add(-time.Hour), 30*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		w.ended[i] = ended
	}
	return w
}

func (w *etcdWalker) now(behind int8) time.Time {
	if behind == 0 {
		return w.base
	}
	return w.cas[behind].Cert.NotBefore.Add(-time.Second)
}

func (w *etcdWalker) leaf(l numberedLeaf, ended int8) *certs.Certificate {
	if l[0] == 0 {
		return nil
	}
	leaf := w.leaves[l[0]]
	if l[0] == ended {
		leaf = w.ended[l[0]]
	}
	return &certs.Certificate{Cert: leaf.Cert, Key: leaf.Key, Links: w.chain(l)}
}

func (w *etcdWalker) generation(g etcdWalkGeneration, number, ended int8) etcdGeneration {
	roots := w.roots(g.Trust)
	if g.Bare {
		roots = nil
	}
	return etcdGeneration{number: int(number), roots: roots, leaves: []*certs.Certificate{w.leaf(g.Leaf, ended)}, full: g.whole(), whole: g.whole()}
}

func (s etcdWalk) newest() etcdWalkGeneration { return s.Gens[s.N-1] }

func (s etcdWalk) full() int8 {
	for i := s.N - 1; i >= s.Forgotten && !s.Lost; i-- {
		if s.Gens[i].whole() {
			return i
		}
	}
	return stopped
}

func (s etcdWalk) startable() bool {
	return !s.Lost && s.Named >= s.Forgotten && s.Gens[s.Named].whole()
}

func (s etcdWalk) serves(i int) bool {
	return s.Members[i] != stopped && int8(i+1) != s.Away && s.Gens[s.Members[i]].Leaf[0] != s.Ended
}

func (s etcdWalk) runsNamed() bool {
	for i := range int(s.Size) {
		if s.Members[i] != s.Named || !s.serves(i) && s.Size > 1 || s.Gens[s.Members[i]].Leaf[0] == s.Ended {
			return false
		}
	}
	return true
}

func (s etcdWalk) restarted() bool {
	return !slices.ContainsFunc(s.API[:], func(a etcdWalkAPIServer) bool { return a.Stale })
}

func (s etcdWalk) key() etcdRunKey {
	least := max(s.full(), s.Forgotten)
	k := etcdRunKey{
		CA: s.CA, Asked: s.Asked, First: !s.Under, Wait: s.Wait, Named: max(0, s.Named-least+1), Startable: s.startable(), Runs: s.runsNamed(), Alone: s.Size == 1 && s.Away != 0,
		Paired: !slices.ContainsFunc(s.API[:], func(a etcdWalkAPIServer) bool { return a.Pair != s.Pair }), Behind: !s.restarted(),
		Bundle: s.Bundle, Pair: s.Pair, Ended: s.Ended, ClockBehind: s.ClockBehind, CAs: s.CAs,
	}
	if !s.Lost {
		k.N = int8(copy(k.Gens[:], s.Gens[least:s.N]))
	}
	return k
}

func (w *etcdWalker) facts(k etcdRunKey) etcdFacts {
	f := etcdFacts{
		members: contract.EtcdMembers{Generation: 1 + int(k.Named), Ready: k.Runs, Stranded: k.Alone},
		bundle:  w.roots(k.Bundle), restarted: !k.Behind,
	}
	for i := k.N - 1; i >= 0; i-- {
		f.know(w.generation(k.Gens[i], i+2, k.Ended))
	}
	return f
}

func (w *etcdWalker) counted(k etcdRunKey) record {
	return w.record(k.CA).counted(w.facts(k).told(), false)
}

func (w *etcdWalker) write(k etcdRunKey) *etcdWrite {
	if done, ok := w.runs[k]; ok {
		return done
	}
	done := w.run(k)
	w.runs[k] = done
	return done
}

func (w *etcdWalker) run(k etcdRunKey) *etcdWrite {
	rec, f, now := w.counted(k), w.facts(k), w.now(k.ClockBehind)
	told := f.told()
	var q *wish
	if lost := rec.own == nil; k.Asked && (lost && !w.patient || !lost && k.First) {
		q = &wish{replace: true}
	}
	pair := w.leaf(k.Pair, k.Ended)
	gone := k.Paired && rec.own != nil && pair != nil && rec.etcdLeaves(f, pair.Cert, now)
	rec, err := rec.step(told, q, false, gone, func(there set) (*certs.Certificate, error) {
		if there.youngerThan(w.cas[k.CAs+1].Cert) || there.has(w.cas[k.CAs+1].Cert) {
			return nil, fmt.Errorf("CA %d is no younger than those there", k.CAs+1)
		}
		return w.cas[k.CAs+1], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	ca := numberedCAOf(rec.authority)
	switch {
	case ca.Own == 0:
		return nil
	case ca != k.CA:
		return &etcdWrite{what: fmt.Sprintf("write CA %+v", ca), record: true, ca: ca}
	case k.Bundle != ca.trusted():
		restarts := rec.restarts(f.bundle, now)
		return &etcdWrite{what: fmt.Sprintf("write the API servers' bundle %b, and a restart: %t", ca.trusted(), restarts), bundle: ca.trusted(), restarts: restarts}
	}
	usable := func(l numberedLeaf) bool { return l[0] == ca.Own && l[0] != k.Ended }
	if !usable(k.Pair) && (pair == nil || !rec.stays(pair, told, f.run(), now)) && !rec.etcdPairWaits(f, now) {
		return &etcdWrite{what: fmt.Sprintf("write the API servers' pair %v", ca.leaf()), pair: ca.leaf()}
	}
	next := etcdWalkGeneration{Trust: ca.trusted(), Leaf: ca.leaf()}
	keeps := false
	if f.newest.number > 0 {
		newest := k.Gens[f.newest.number-2].Leaf
		if keeps = usable(newest) || rec.etcdStays(f, now); keeps {
			next.Leaf = newest
		}
	}
	if rec.etcdRolls(f, keeps, k.Startable, now) {
		return &etcdWrite{what: fmt.Sprintf("write generation {%b|%v}", next.Trust, next.Leaf), generation: next}
	}
	return nil
}

func (s etcdWalk) pruned() etcdWalk {
	least := s.Named
	for _, on := range s.Members[:s.Size] {
		if on != stopped {
			least = min(least, on)
		}
	}
	var gens [walkGenerations]etcdWalkGeneration
	copy(gens[:], s.Gens[least:s.N])
	s.Gens, s.N, s.Named, s.Forgotten = gens, s.N-least, s.Named-least, max(0, s.Forgotten-least)
	for i := range s.Size {
		if s.Members[i] != stopped {
			s.Members[i] -= least
		}
	}
	return s
}

func (w *etcdWalker) written(s etcdWalk) *etcdStep {
	done := w.write(s.key())
	if done == nil {
		return nil
	}
	t := s
	switch {
	case done.record && done.ca.Own == s.CAs+1:
		k := s.key()
		t.CAs++
		t.CA, t.Middle, t.Old, t.Wait = done.ca, done.ca, done.ca.Replaced, s.Wait && s.Under && s.CA.Own != 0 && w.counted(k).own != nil
		t.Under, t.Deleted = true, false
	case done.record:
		t.CA = done.ca
	case done.bundle != 0:
		t.Bundle, t.Gone = done.bundle, s.Gone|s.Bundle&^done.bundle
		for i := range t.API {
			t.API[i].Stale = t.API[i].Stale || done.restarts
		}
	case done.pair != numberedLeaf{}:
		t.Pair = done.pair
	case s.N == walkGenerations:
		w.t.Fatal("the walk has no place for another generation")
	default:
		if s.Lost {
			t.Forgotten = s.N
		}
		t.Deleted = s.Deleted && !s.Lost && s.newest().Leaf[0] != s.Ended
		t.Gens[s.N], t.Lost = done.generation, false
		t.N++
	}
	return &etcdStep{done.what, t}
}

func (w *etcdWalker) over(s etcdWalk) bool {
	return s.Asked && s.Under && s.CA.Own != 0 && s.CA.Replaced == 0 && s.Bundle == s.CA.trusted() && s.restarted() &&
		!s.Lost && s.Named == s.N-1 && s.runsNamed() && s.newest() == etcdWalkGeneration{Trust: s.Bundle, Leaf: s.CA.leaf()}
}

func (w *etcdWalker) mutual(s etcdWalk, i, j int) bool {
	a, b := s.Gens[s.Members[i]], s.Gens[s.Members[j]]
	return w.accepts(a.Trust, b.Leaf) && w.accepts(b.Trust, a.Leaf)
}

func (w *etcdWalker) othersServe(s etcdWalk, i int) bool {
	for j := range int(s.Size) {
		if j != i && (!s.serves(j) || !w.mutual(s, i, j)) {
			return false
		}
	}
	return true
}

func (w *etcdWalker) findsEtcd(s etcdWalk, trust caNumbers, pair numberedLeaf) bool {
	for i := range int(s.Size) {
		if s.serves(i) && pair[0] != s.Ended && w.accepts(trust, s.Gens[s.Members[i]].Leaf) && w.accepts(s.Gens[s.Members[i]].Trust, pair) {
			return true
		}
	}
	return false
}

func (w *etcdWalker) steps(s etcdWalk) []etcdStep {
	var out []etcdStep
	add := func(what string, change func(*etcdWalk)) {
		t := s
		change(&t)
		out = append(out, etcdStep{what, t})
	}
	written := w.written(s)
	if written != nil {
		out = append(out, *written)
	}
	if written == nil && w.over(s) {
		add("the rotation is over", func(t *etcdWalk) {
			t.Past |= s.Old
			t.Asked, t.Wait, t.Under, t.Old, t.Deleted = s.Wait, false, false, 0, false
		})
	}
	if s.ClockBehind != 0 {
		add("the operator's clock comes to the time of the others", func(t *etcdWalk) { t.ClockBehind = 0 })
	}
	if s.Away != 0 {
		add(fmt.Sprintf("member %d is back", s.Away-1), func(t *etcdWalk) { t.Away = 0 })
	}
	if full := s.full(); full > s.Named {
		add("the Etcd names the newest generation", func(t *etcdWalk) { t.Named = full; *t = t.pruned() })
	}
	for i := range int(s.Size) {
		if on := s.Members[i]; s.startable() && (on == stopped || on != s.Named && w.othersServe(s, i)) {
			add(fmt.Sprintf("member %d restarts", i), func(t *etcdWalk) { t.Members[i] = s.Named; *t = t.pruned() })
		}
	}
	for k, a := range s.API {
		to := func(what string, now etcdWalkAPIServer) {
			switch {
			case now == a:
			case w.quiet:
				add("every API server "+what, func(t *etcdWalk) { t.API = [walkAPIServers]etcdWalkAPIServer{now, now} })
			default:
				add(fmt.Sprintf("API server %d %s", k, what), func(t *etcdWalk) { t.API[k] = now })
			}
		}
		if s.Bundle != 0 {
			if s.Pair[0] != 0 && w.findsEtcd(s, s.Bundle, s.Pair) {
				to("restarts", etcdWalkAPIServer{s.Bundle, s.Bundle, s.Pair, false})
			}
			to("gets its bundle from the kubelet", etcdWalkAPIServer{a.Trust, s.Bundle, a.Pair, a.Stale})
		}
		if s.Pair[0] != 0 {
			to("gets its pair from the kubelet", etcdWalkAPIServer{a.Trust, a.File, s.Pair, a.Stale})
		}
	}
	if len(out) == 0 && w.person && !s.Deleted && !s.Lost && !s.runsNamed() {
		add("A PERSON deletes the members, all at once", func(t *etcdWalk) {
			t.Deleted = true
			for i := range t.Size {
				t.Members[i] = stopped
			}
			*t = t.pruned()
		})
	}
	return out
}

func (w *etcdWalker) events(s etcdWalk, kinds string) []etcdStep {
	if s.Left == 0 {
		return nil
	}
	var out []etcdStep
	add := func(kind, what string, change func(*etcdWalk)) {
		if strings.Contains(kinds, kind) {
			t := s
			t.Left--
			change(&t)
			out = append(out, etcdStep{"* " + what, t})
		}
	}
	switch {
	case !s.Asked:
		add("l", "A ROTATION", func(t *etcdWalk) { t.Asked = true })
	case s.Under && !s.Wait:
		add("n", "ANOTHER OBJECT", func(t *etcdWalk) { t.Wait = true })
	}
	if s.ClockBehind == 0 {
		add("i", "AN OPERATOR WHOSE CLOCK IS BEHIND THE NEWEST CA TAKES OVER", func(t *etcdWalk) { t.ClockBehind = s.CAs })
	}
	if s.CA.Own != 0 {
		add("k", "THE CA'S SECRET is lost", func(t *etcdWalk) { t.CA = numberedCA{} })
	} else {
		add("c", "THE FIRST COPY of the CA's Secret comes back", func(t *etcdWalk) { t.CA, t.Under, t.Old = numberedCA{Own: 1}, false, 0 })
		add("C", "THE FIRST COPY of the CA's Secret comes back, and no object is there any more", func(t *etcdWalk) { t.CA, t.Under, t.Old, t.Asked, t.Wait = numberedCA{Own: 1}, false, 0, false, false })
		if s.Middle.Own != 0 {
			add("m", "THE COPY FROM THE MIDDLE of the last rotation comes back", func(t *etcdWalk) { t.CA = s.Middle })
		}
	}
	if s.Bundle != 0 {
		add("b", "THE BUNDLE is lost", func(t *etcdWalk) { t.Bundle = 0 })
	}
	if s.Bundle != 1<<1 {
		add("B", "THE FIRST COPY OF THE BUNDLE is put over it", func(t *etcdWalk) { t.Bundle = 1 << 1 })
	}
	if !s.Lost {
		add("g", "ALL SECRETS OF ETCD'S GENERATIONS are lost", func(t *etcdWalk) { t.Lost = true })
		if s.newest().whole() {
			add("t", "A CERTIFICATE OF THE NEWEST GENERATION is lost", func(t *etcdWalk) { t.Gens[s.N-1].Torn = true })
		}
		for i := s.Forgotten; i < s.N; i++ {
			if s.Gens[i].whole() {
				add("r", fmt.Sprintf("THE ROOTS OF GENERATION %d are lost", i), func(t *etcdWalk) { t.Gens[i].Bare = true })
			}
		}
	}
	if s.Pair[0] != 0 {
		add("p", "THE API SERVERS' PAIR is lost", func(t *etcdWalk) { t.Pair = numberedLeaf{} })
	}
	if s.CA.Own == 0 && s.Ended == 0 {
		add("x", "THE LEAVES that the lost CA has signed END", func(t *etcdWalk) { t.Ended = s.newest().Leaf[0] })
	}
	if s.Away == 0 {
		for i := range s.Size {
			add("a", fmt.Sprintf("MEMBER %d GOES AWAY", i), func(t *etcdWalk) { t.Away = i + 1 })
		}
	}
	if !s.Saved.Made && !s.Lost && s.Asked && s.Under {
		add("s", "A COPY of the management cluster is made", func(t *etcdWalk) {
			t.Left++
			t.Saved = etcdWalkSaved{true, s.Old, s.Gens, s.N, s.Named, s.Members, s.Bundle, s.Pair, s.API}
		})
	}
	if c := s.Saved; c.Made && !s.Asked && s.CA.Own != 0 {
		add("s", "THE MANAGEMENT CLUSTER comes back from that copy, with its pods, and the newest copy of the CA's Secret after it", func(t *etcdWalk) {
			t.Gens, t.N, t.Named, t.Members, t.Bundle, t.Pair, t.API = c.Gens, c.N, c.Named, c.Members, c.Bundle, c.Pair, c.API
			t.Saved, t.Lost, t.Forgotten, t.Asked, t.Under, t.Old, t.Deleted = etcdWalkSaved{}, false, 0, true, true, c.Old, false
		})
	}
	if first := (etcdWalkGeneration{Trust: 1 << 1, Leaf: numberedLeaf{1}}); s.newest() != first && !s.Lost {
		add("y", "THE MANAGEMENT CLUSTER comes back from the first day, with its pods, and the newest copy of the CA's Secret after it", func(t *etcdWalk) {
			t.Gens, t.N, t.Named, t.Forgotten, t.Members = [walkGenerations]etcdWalkGeneration{first}, 1, 0, 0, [3]int8{}
			t.Bundle, t.Pair = first.Trust, first.Leaf
			for i := range t.API {
				t.API[i] = etcdWalkAPIServer{first.Trust, first.Trust, first.Leaf, false}
			}
		})
	}
	return out
}

func (w *etcdWalker) broken(s etcdWalk) string {
	if w.quiet {
		return ""
	}
	if back := s.Bundle & s.Gone; back != 0 && !w.blind {
		return fmt.Sprintf("the bundle holds CAs %b again, which had left it", back)
	}
	for k, a := range s.API {
		if back := a.Trust & s.Past; back != 0 && !w.blind {
			return fmt.Sprintf("API server %d trusts CAs %b again, which a finished rotation has taken away", k, back)
		}
	}
	lodia := s.Gens[max(s.full(), s.Named)]
	for i, on := range s.Members[:s.Size] {
		if on == stopped {
			continue
		}
		a := s.Gens[on]
		for j, other := range s.Members[:s.Size] {
			if other != stopped && !w.accepts(a.Trust, s.Gens[other].Leaf) {
				return fmt.Sprintf("member %d on %v refuses member %d on %v", i, a, j, s.Gens[other])
			}
		}
		if !w.accepts(a.Trust, lodia.Leaf) || !w.accepts(lodia.Trust, a.Leaf) {
			return fmt.Sprintf("member %d on %v and Lodia on %v refuse each other", i, a, lodia)
		}
		for k, p := range s.API {
			switch {
			case !w.accepts(a.Trust, p.Pair):
				return fmt.Sprintf("member %d on %v refuses API server %d with %v", i, a, k, p.Pair)
			case !w.accepts(p.Trust, a.Leaf):
				return fmt.Sprintf("API server %d with %b refuses member %d on %v", k, p.Trust, i, a)
			}
		}
	}
	return ""
}

func (w *etcdWalker) rest(s etcdWalk) string {
	switch lost := w.counted(s.key()).own == nil; {
	case s.CA.Own == 0:
	case lost && s.CA.Own == s.CAs:
		return "at rest, the newest CA counts as an old copy"
	case lost, s.CA.Replaced == 0 && !s.Asked && s.N == 1 && !s.Lost:
	default:
		return fmt.Sprintf("stuck: %+v", s)
	}
	return ""
}

func TestNoOrderOfEventsHasEtcdRefuseAMemberAnAPIServerOrLodia(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, kinds    string
		size           int8
		events         int8
		patient, quiet bool
		person         bool
	}{
		{"a rotation", "l", 3, 1, false, false, false},
		{"a rotation", "l", 1, 1, false, false, false},
		{"rotations, and what is lost", "lnkbp", 3, 3, false, false, false},
		{"rotations, and what is lost", "lnkbp", 1, 4, false, false, false},
		{"rotations, a certificate that is lost, and a member that is away", "lnbat", 3, 4, false, false, false},
		{"rotations, and a certificate that is lost", "lnbpt", 1, 4, false, false, false},
		{"rotations, what is lost of a generation, and a member that is away", "lnart", 3, 4, false, false, false},
		{"rotations, what is lost of a generation, and a member that is away", "lnart", 1, 4, false, false, false},
		{"old copies", "lnkcCmp", 3, 3, false, false, false},
		{"old copies", "lnkcCmp", 1, 4, false, false, false},
		{"what is lost, and an old copy", "lkbc", 3, 4, false, false, false},
		{"an old bundle, or all of it from the first day", "lnBy", 3, 3, false, false, false},
		{"all of it from the middle of a rotation, and what is lost waits for ifLost", "lks", 1, 3, true, false, false},
		{"all of it from the middle of a rotation", "lks", 1, 2, false, false, false},
		{"a member that is away", "lnkac", 3, 3, false, false, false},
		{"an operator whose clock is behind", "lnkbi", 3, 3, false, false, false},
		{"an operator whose clock is behind", "lnkbi", 1, 4, false, false, false},
		{"a way on without a person, whatever is lost of one etcd or has ended", "lnkbpgxart", 1, 4, false, true, false},
		{"a way on without a person, whatever is lost but etcd's certificates", "lnkbpa", 3, 4, false, true, false},
		{"a way on without a person, whatever is lost but etcd's key", "lnbpgart", 3, 4, false, true, false},
		{"a way on, whatever is lost, away or has ended", "lnkbpgxart", 3, 4, false, true, true},
	} {
		t.Run(fmt.Sprintf("%s, %d members", c.name, c.size), func(t *testing.T) {
			t.Parallel()
			w := newEtcdWalker(t)
			first := numberedLeaf{1}
			begin := etcdWalk{CA: numberedCA{Own: 1}, N: 1, Size: c.size, Bundle: 1 << 1, Pair: first, CAs: 1, Left: c.events}
			begin.Gens[0] = etcdWalkGeneration{Trust: 1 << 1, Leaf: first}
			for k := range begin.API {
				begin.API[k] = etcdWalkAPIServer{begin.Bundle, begin.Bundle, first, false}
			}
			w.patient, w.quiet, w.person, w.blind = c.patient, c.quiet, c.person, strings.ContainsAny(c.kinds, "bBgys")
			walk(t, begin, walkSpace[etcdWalk]{
				steps:  w.steps,
				events: func(s etcdWalk) []etcdStep { return w.events(s, c.kinds) },
				broken: w.broken,
				rest:   w.rest,
				cut:    func(s etcdWalk) bool { return s.CAs == walkCAs-1 && s.Asked && (s.Old == 0 || s.Wait || s.CA.Own == 0) },
			})
		})
	}
}
