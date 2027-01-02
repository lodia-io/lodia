// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/certs"
)

const walkSigners = 8

type walkGrace int8

const (
	noneNamed walkGrace = iota
	zeroSeconds
	anHour
	leftOut
)

func (g walkGrace) seconds() *int64 {
	return map[walkGrace]*int64{zeroSeconds: new(int64(0)), anHour: new(int64(3600)), leftOut: new(signerGrace)}[g]
}

type numberedSigner struct {
	Own, Pair, For int8
	Replaced       caNumbers
	Grace          walkGrace
	Since          bool
}

func (s numberedSigner) old() caNumbers { return before(s.Own) | s.Replaced }

func (s numberedSigner) trusted() caNumbers {
	return numberedCA{Own: s.Own, Replaced: s.Replaced}.trusted()
}

type walkedRotation struct {
	There, Word bool
	Grace       walkGrace
}

type signerWalk struct {
	First           bool
	Secret          numberedSigner
	Phase           int8
	Due             bool
	Bundle          caNumbers
	API             [2]caNumbers
	Restarts        [2]bool
	Away            bool
	Manager         int8
	Nodes, Told     [2]int8
	Driver, Waiting walkedRotation
	Drives          int8
	Ended, Past     caNumbers
	Barred          caNumbers
	Leaked          bool
	Middle          [2]numberedSigner
	Aged, Copied    bool
	CopyAged        bool
	Unsigned        bool
	Behind          bool
	ClockBehind     bool
	Made, Left      int8
}

type signerStep = walkStep[signerWalk]

type signerWalker struct {
	t       *testing.T
	base    time.Time
	signers [walkSigners]*certs.Certificate
	runs    map[signerWalk][]signerStep
}

func newSignerWalker(t *testing.T) *signerWalker {
	t.Helper()
	w := &signerWalker{t: t, base: time.Now().Truncate(time.Second), runs: map[signerWalk][]signerStep{}}
	for k := 1; k < walkSigners; k++ {
		c, err := certs.NewCA(signerSubject+"@"+strconv.Itoa(k), w.base.Add(time.Duration(k)*time.Second-time.Hour), 365*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		w.signers[k] = c
	}
	return w
}

func (w *signerWalker) set(s caNumbers) set {
	var out set
	for k := int8(1); k < walkSigners; k++ {
		if s.has(k) {
			out = append(out, w.signers[k].Cert)
		}
	}
	return out
}

func numbersOf(s set) caNumbers { return numberedCAOf(authority{replaced: s}).Replaced }

func (w *signerWalker) held(s numberedSigner) signer {
	out := signer{pair: w.signers[s.Pair]}
	if s.Own == 0 {
		return out
	}
	out.own, out.replaced, out.grace = &certs.Certificate{Cert: w.signers[s.Own].Cert, Key: w.signers[s.Own].Key}, w.set(s.Replaced), s.Grace.seconds()
	if s.For > 0 {
		out.uids = []types.UID{types.UID(strconv.Itoa(int(s.For)))}
	}
	if s.Since {
		out.since = w.base
	}
	return out
}

func numberedSignerOf(s signer) numberedSigner {
	out := numberedSigner{Replaced: numbersOf(s.replaced), Since: !s.since.IsZero()}
	if s.own != nil {
		out.Own = numberOf(s.own.Cert.Subject.CommonName)
	}
	if s.pair != nil {
		out.Pair = numberOf(s.pair.Cert.Subject.CommonName)
	}
	for _, uid := range s.uids {
		out.For = numberOf("@" + string(uid))
	}
	for _, g := range []walkGrace{zeroSeconds, anHour, leftOut} {
		if s.grace != nil && *s.grace == *g.seconds() {
			out.Grace = g
		}
	}
	return out
}

func (w *signerWalker) now(s signerWalk) time.Time {
	switch {
	case s.ClockBehind:
		return w.base.Add(-30 * time.Minute)
	case s.Due:
		return w.base.Add(300 * 24 * time.Hour)
	}
	return w.base.Add([...]time.Duration{-time.Minute, 30 * time.Minute, 31 * 24 * time.Hour}[s.Phase])
}

func (s signerWalk) taken(restarted bool) bool {
	return s.API[0] == s.Bundle && (s.Away || s.API[1] == s.Bundle) && (!restarted || s.Restarts == [2]bool{})
}

func (s signerWalk) outdated() bool { return s.Bundle>>(s.Secret.Own+1) != 0 }

func (s signerWalk) open() bool {
	return s.Driver.There && s.Drives > 0 && s.Secret.For == s.Drives && !s.outdated()
}

func (s signerWalk) asks() walkedRotation {
	asks := s.Waiting
	if driver := s.Driver; driver.There && !s.open() {
		if !asks.There || driver.Grace < asks.Grace {
			asks.Grace = driver.Grace
		}
		asks.There, asks.Word = true, asks.Word || driver.Word
	}
	return asks
}

func (s signerWalk) bare() bool { return !s.First && s.Bundle == 0 && s.Secret.Own == 0 }

func before(first int8) caNumbers { return (caNumbers(1)<<first - 1) &^ 1 }

func (w *signerWalker) run(s signerWalk) []signerStep {
	if steps, ok := w.runs[s]; ok {
		return steps
	}
	steps := w.write(s)
	w.runs[s] = steps
	return steps
}

func (w *signerWalker) write(s signerWalk) []signerStep {
	told, held := w.set(s.Bundle), w.held(s.Secret)
	if s.First {
		told = nil
	}
	held.record = held.beside(told)
	var asked *wish
	var lowest *int64
	if s.open() {
		lowest = s.Driver.Grace.seconds()
	}
	asks := s.asks()
	if asks.There {
		asked = &wish{uids: []types.UID{types.UID(strconv.Itoa(int(s.Made + 1)))}, grace: asks.Grace.seconds(), replace: asks.Word}
		if asks.Grace == zeroSeconds {
			lowest = asked.grace
		}
	}
	if s.First && s.Secret.Own == 0 {
		asked = &wish{replace: true}
	}
	if s.bare() && (asked == nil || !asked.replace) {
		return nil
	}
	held.lower(lowest)
	facts := signerFacts{lentFacts: lentFacts{lives: signerGrace, open: s.open(), taken: s.taken(held.restartsFirst()) && !s.ClockBehind}, first: s.First, within: 5 * time.Minute}
	next, err := held.step(told, asked, facts, w.now(s), func(there set) (*certs.Certificate, error) {
		if c := w.signers[s.Made+1]; there.has(c.Cert) || there.youngerThan(c.Cert) {
			return nil, fmt.Errorf("signer %d is no younger than those there", s.Made+1)
		}
		return w.signers[s.Made+1], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	trust := func(t signerWalk) signerWalk {
		t.Bundle = t.Secret.trusted()
		if s.First {
			return t
		}
		if s.Bundle == 0 || s.Bundle&^t.Bundle != 0 && next.past(set{next.own.Cert}, signerGrace) == nil {
			t.Restarts = [2]bool{true, true}
		}
		return t
	}
	if out := numberedSignerOf(next); out != s.Secret {
		t := s
		t.Secret = out
		switch {
		case out.Own > s.Made:
			t.Made, t.Due = s.Made+1, false
			if out.For > 0 {
				t.Driver, t.Waiting, t.Drives, t.Told = asks, walkedRotation{}, out.Own, [2]int8{}
				t.Middle, t.Aged = [2]numberedSigner{out}, false
				if out.Grace == zeroSeconds {
					t.Barred |= before(out.Own)
				}
			}
			if out.Grace == zeroSeconds {
				t.Ended |= before(out.Own)
			}
		case out.Grace == zeroSeconds && s.Secret.Grace != zeroSeconds:
			t.Ended, t.Told = s.Ended|s.Secret.old(), [2]int8{}
		}
		if out.Since && !next.since.Equal(held.since) {
			t.Phase, t.Unsigned = 0, false
			if out.For > 0 && out.For == t.Drives {
				t.Middle[1] = out
			}
		}
		steps := []signerStep{{fmt.Sprintf("write the signers %+v", out), t}}
		if out.trusted() != s.Bundle {
			steps = append(steps, signerStep{fmt.Sprintf("write the signers %+v and the bundle %b", out, out.trusted()), trust(t)})
		}
		return steps
	}
	if bundle := s.Secret.trusted(); bundle != s.Bundle {
		return []signerStep{{fmt.Sprintf("write the bundle %b", bundle), trust(s)}}
	}
	return nil
}

func (s signerWalk) over() bool {
	return s.open() && s.Secret.Pair == s.Secret.Own && s.Secret.Replaced == 0 && s.Phase > 0 && s.Bundle == s.Secret.trusted() && s.Restarts == [2]bool{}
}

func (w *signerWalker) steps(s signerWalk) []signerStep {
	var out []signerStep
	add := func(what string, change func(*signerWalk)) {
		t := s
		change(&t)
		out = append(out, signerStep{what, t})
	}
	written := w.run(s)
	out = append(out, written...)
	if s.First {
		if len(written) == 0 {
			add("the first etcd is there, and the API servers start", func(t *signerWalk) { t.First, t.Restarts = false, [2]bool{true, true} })
		}
		return out
	}
	if s.ClockBehind {
		add("the operator's clock comes to the time of the others", func(t *signerWalk) { t.ClockBehind = false })
	}
	if s.Secret.Since && s.Phase == 0 && s.Manager == s.Secret.Pair {
		add("the controller manager is sure to sign with it", func(t *signerWalk) { t.Phase = 1 })
	}
	renewed := func(k int8) bool { return !s.Secret.old().has(k) || s.Ended.has(k) }
	if s.Secret.Since && s.Phase == 1 && (s.Secret.Grace != leftOut || renewed(s.Nodes[0]) && renewed(s.Nodes[1])) {
		add("the grace is over", func(t *signerWalk) { t.Phase, t.Aged, t.CopyAged, t.Ended = 2, true, s.Copied, s.Ended|s.Secret.old() })
	}
	if s.over() && len(written) == 0 {
		add("the rotation is over", func(t *signerWalk) {
			t.Past |= before(s.Drives)
			t.Driver, t.Drives, t.Told = walkedRotation{}, 0, [2]int8{}
		})
	}
	for i := range s.API {
		if s.API[i] != s.Bundle && s.Bundle != 0 && (i == 0 || !s.Away) {
			add(fmt.Sprintf("API server %d takes the bundle", i), func(t *signerWalk) { t.API[i] = s.Bundle })
		}
		if s.Restarts[i] && s.Bundle != 0 {
			add(fmt.Sprintf("API server %d restarts", i), func(t *signerWalk) {
				t.API[i], t.Restarts[i], t.Away = s.Bundle, false, s.Away && i == 0
			})
		}
	}
	if s.Away && !s.Restarts[1] && s.Bundle != 0 {
		add("the node of API server 1 is back, and brings it the bundle", func(t *signerWalk) { t.Away, t.API[1] = false, s.Bundle })
	}
	if s.Secret.Pair != 0 && s.Manager != s.Secret.Pair {
		add(fmt.Sprintf("the controller manager takes signer %d", s.Secret.Pair), func(t *signerWalk) { t.Manager = s.Secret.Pair })
	}
	for n, k := range s.Nodes {
		if k == 0 && s.Manager != 0 {
			add(fmt.Sprintf("node %d joins with a certificate of signer %d", n, s.Manager), func(t *signerWalk) { t.Nodes[n] = s.Manager })
		}
		if k != s.Manager && (s.API[0].has(k) || s.API[1].has(k)) {
			add(fmt.Sprintf("node %d gets a certificate of signer %d for its own", n, s.Manager), func(t *signerWalk) {
				t.Nodes[n], t.Told[n], t.Leaked = s.Manager, 0, s.Barred.has(k) && !s.Barred.has(s.Manager) && !s.Behind
			})
		}
	}
	return out
}

func (w *signerWalker) events(s signerWalk, kinds string) []signerStep {
	if s.Left == 0 {
		return nil
	}
	var out []signerStep
	add := func(kind, what string, change func(*signerWalk)) {
		if strings.Contains(kinds, kind) {
			t := s
			t.Left--
			if change(&t); !t.Driver.There && t.Secret.For != t.Drives && (t.Bundle == 0 || t.Bundle&t.Barred != 0) {
				t.Barred &= t.Past
			}
			out = append(out, signerStep{"* " + what, t})
		}
	}
	for _, o := range []struct {
		kind, what string
		grace      walkGrace
	}{{"r", "AN OBJECT without a grace", leftOut}, {"h", "AN OBJECT with an hour", anHour}, {"z", "AN OBJECT with 0", zeroSeconds}} {
		if !s.Waiting.There || o.grace < s.Waiting.Grace {
			add(o.kind, o.what, func(t *signerWalk) { t.Waiting.There, t.Waiting.Grace = true, o.grace })
		}
	}
	if s.Waiting.There && s.Waiting.Grace == zeroSeconds && !s.Waiting.Word {
		add("w", "THE ONE THAT WAITS SAYS REPLACE", func(t *signerWalk) { t.Waiting.Word = true })
	}
	if s.Driver.There && s.Driver.Grace == zeroSeconds && !s.Driver.Word && !s.open() {
		add("w", "THE ONE THAT WAITS AGAIN SAYS REPLACE", func(t *signerWalk) { t.Driver.Word = true })
	}
	if s.open() && s.Driver.Grace == leftOut {
		add("l", "ITS GRACE IS LOWERED to an hour", func(t *signerWalk) { t.Driver.Grace = anHour })
	}
	if s.Driver.There {
		add("x", "THE OBJECT IS DELETED", func(t *signerWalk) { t.Driver = walkedRotation{} })
	}
	if s.open() && s.Secret.Since && s.Secret.Replaced != 0 && s.Secret.Grace == anHour && s.Phase == 1 && !s.ClockBehind {
		for n := range s.Nodes {
			add("j", fmt.Sprintf("NODE %d JOINS AGAIN, since the object says Prepared: signer %d", n, s.Manager), func(t *signerWalk) { t.Nodes[n], t.Told[n] = s.Manager, s.Manager })
		}
	}
	if !s.ClockBehind {
		add("t", "AN OPERATOR WHOSE CLOCK IS BEHIND TAKES OVER", func(t *signerWalk) { t.ClockBehind = true })
	}
	if !s.Due && s.Secret.Own != 0 && s.Secret.Replaced == 0 && s.Secret.Since && s.Phase == 2 {
		add("d", "THE SIGNER is due", func(t *signerWalk) { t.Due = true })
	}
	if !s.Away {
		add("u", "THE NODE OF API SERVER 1 is cut off from the management cluster", func(t *signerWalk) { t.Away = true })
	}
	if s.Secret != (numberedSigner{}) {
		add("s", "THE SECRET is lost, and the object under way waits again", func(t *signerWalk) {
			t.Secret, t.Unsigned, t.Due = numberedSigner{}, true, false
		})
	}
	for _, stored := range [...]numberedSigner{{Own: 1, Pair: 1, Grace: leftOut, Since: true}, s.Middle[0], s.Middle[1]} {
		if stored.Own != 0 && stored != s.Secret && !s.CopyAged {
			add("c", fmt.Sprintf("A COPY, %+v, takes the place of the Secret, and of an older one within its grace", stored), func(t *signerWalk) {
				if t.Secret, t.Copied, t.Unsigned, t.Due, t.Phase = stored, true, true, false, 0; stored.Since && s.Aged {
					t.Phase = 2
				}
			})
		}
	}
	if s.Bundle != 0 {
		add("b", "THE BUNDLE is lost", func(t *signerWalk) { t.Bundle = 0 })
	} else {
		add("y", "THE BUNDLE comes back from API server 0, which runs", func(t *signerWalk) { t.Bundle, t.Restarts = s.API[0], [2]bool{true, true} })
	}
	if s.Bundle != 1<<1 {
		add("p", "THE FIRST COPY of the bundle is put over it", func(t *signerWalk) { t.Bundle, t.Behind = 1<<1, true })
	}
	return out
}

func (w *signerWalker) broken(s signerWalk, blind bool) string {
	if s.Leaked {
		return fmt.Sprintf("a node got a certificate of signer %d for one from before a rotation with 0", s.Manager)
	}
	for i, a := range s.API {
		if back := a & s.Past; back != 0 && !blind {
			return fmt.Sprintf("API server %d trusts signers %b again, which a finished rotation has taken away", i, back)
		}
		if old := a & before(s.Drives); s.over() && old != 0 {
			return fmt.Sprintf("over, and API server %d still trusts signers %b", i, old)
		}
		if s.Behind || a == 0 || i == 1 && s.Away {
			continue
		}
		for n, k := range s.Nodes {
			if k == 0 {
				continue
			}
			if s.Told[n] == k && !a.has(k) {
				return fmt.Sprintf("API server %d refuses node %d of signer %d, which joined again when the object said Prepared", i, n, k)
			}
			if !a.has(k) && !s.Ended.has(k) {
				return fmt.Sprintf("API server %d with signers %b refuses node %d of signer %d", i, a, n, k)
			}
		}
		if s.Manager != 0 && !a.has(s.Manager) && !s.Ended.has(s.Manager) {
			return fmt.Sprintf("API server %d with signers %b refuses what the controller manager signs now, by %d", i, a, s.Manager)
		}
	}
	if s.Secret.Pair == 0 && !s.Unsigned && !s.First {
		return "a controller manager that starts finds no signer"
	}
	return ""
}

func (w *signerWalker) rest(s signerWalk, blind bool) string {
	if s.Behind {
		healed := s
		healed.Behind = false
		if why := w.broken(healed, blind); why != "" {
			return "at rest, " + why
		}
	}
	if !s.bare() && (s.Waiting.There || s.Driver.There || s.Bundle == 0 || s.Secret.Own == 0 || s.Secret.Pair != s.Secret.Own || s.Secret.Replaced != 0) {
		return fmt.Sprintf("stuck: %+v", s)
	}
	return ""
}

func TestNoOrderOfEventsHasTheKubeletSignerRefuseWhoIsToBeLetInOrLetInWhoIsNot(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, kinds string
		events      int8
		before      walkGrace
	}{
		{"one rotation", "rhz", 1, noneNamed},
		{"the renewal, and an operator whose clock is behind", "dt", 3, noneNamed},
		{"rotations that come, wait, are lowered and go", "rhzlxjdt", 4, noneNamed},
		{"an API server on a node that is cut off", "rhzlxus", 4, noneNamed},
		{"what is lost, and old copies", "hzjsc", 4, noneNamed},
		{"what is lost, and the bundle", "rhzwsby", 4, noneNamed},
		{"an old copy of the bundle", "rhzxjdp", 3, noneNamed},
		{"an object from before the first signer", "zlxs", 3, leftOut},
		{"an object with 0 from before the first signer", "hxs", 3, zeroSeconds},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newSignerWalker(t)
			first := numberedSigner{Own: 1, Pair: 1, Grace: leftOut, Since: true}
			begin := signerWalk{Secret: first, Phase: 2, Bundle: 1 << 1, API: [2]caNumbers{1 << 1, 1 << 1}, Manager: 1, Nodes: [2]int8{1, 1}, Made: 1, Left: c.events}
			if c.before != noneNamed {
				begin = signerWalk{First: true, Waiting: walkedRotation{There: true, Grace: c.before}, Left: c.events}
			}
			blind := strings.ContainsAny(c.kinds, "bp")
			walk(t, begin, walkSpace[signerWalk]{
				steps:  w.steps,
				events: func(s signerWalk) []signerStep { return w.events(s, c.kinds) },
				broken: func(s signerWalk) string { return w.broken(s, blind) },
				rest:   func(s signerWalk) string { return w.rest(s, blind) },
				cut:    func(s signerWalk) bool { return s.Made >= walkSigners-1 },
			})
		})
	}
}
