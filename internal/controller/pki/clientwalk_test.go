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

const (
	walkCAs  = 6
	walkKeys = 8
)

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

type numberedSigner struct{ Key, By int8 }

type signerNumbers uint64

func oneSigner(s numberedSigner) signerNumbers {
	if s.Key == 0 {
		return 0
	}
	return 1 << (uint(s.Key)*walkCAs + uint(s.By))
}

func (s signerNumbers) list() []numberedSigner {
	var out []numberedSigner
	for k := int8(1); k < walkKeys; k++ {
		for b := int8(1); b < walkCAs; b++ {
			if s&oneSigner(numberedSigner{k, b}) != 0 {
				out = append(out, numberedSigner{k, b})
			}
		}
	}
	return out
}

func (s signerNumbers) key(k int8) bool {
	return k > 0 && s>>(uint(k)*walkCAs)&(1<<walkCAs-1) != 0
}

type numberedBundle struct {
	CAs     caNumbers
	Signers signerNumbers
}

type numberedSecret struct {
	Current, Next numberedSigner
	Replaced      signerNumbers
}

type clientWalk struct {
	CA                          numberedCA
	Revoke, AtOnce, Since       bool
	Grace                       bool
	Signer                      numberedSecret
	Due                         bool
	Bundle                      numberedBundle
	Kubeconfig                  numberedLeaf
	API                         [2]numberedBundle
	Streams                     [2]bool
	Client                      numberedLeaf
	Manager                     numberedSigner
	Nodes                       [2]int8
	Asked, AskRevoke, AskAtOnce bool
	Wait, WaitRevoke, WaitZero  bool
	AskWord, WaitWord           bool
	Deleted                     bool
	Old                         caNumbers
	OldKeys, EndKeys            uint8
	Past                        caNumbers
	PastKeys                    uint8
	Ended                       uint8
	Middle                      numberedCA
	MiddleRevoke, MiddleAtOnce  bool
	MiddleSince                 bool
	MiddleKeys                  uint8
	Told                        [2]int8
	Astray, Behind, Unsigned    bool
	ClockBehind                 bool
	CAs, Keys, Left             int8
}

type clientStep = walkStep[clientWalk]

type walkCertificates struct {
	t        *testing.T
	base     time.Time
	cas      [walkCAs]*certs.Certificate
	leaves   [walkCAs]*certs.Certificate
	signers  [walkKeys][walkCAs]*certs.Certificate
	links    [walkCAs][walkCAs]*x509.Certificate
	accepted map[acceptance]bool
	runs     map[clientWalk]*clientStep
	together bool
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
	certify := func(c *x509.Certificate, by int) *x509.Certificate {
		link, err := w.cas[by].Certify(c, c.NotAfter)
		if err != nil {
			t.Fatal(err)
		}
		return link
	}
	for i := 1; i < walkCAs; i++ {
		for by := 1; by < walkCAs; by++ {
			w.links[i][by] = certify(w.cas[i].Cert, by)
		}
	}
	for k := 1; k < walkKeys; k++ {
		first := must(w.cas[1].Issue(certs.Profile{CommonName: "kubelet-signer@" + strconv.Itoa(k), CA: true}, made(k), 365*24*time.Hour))
		for by := 1; by < walkCAs; by++ {
			w.signers[k][by] = &certs.Certificate{Cert: certify(first.Cert, by), Key: first.Key}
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

func (w *walkCertificates) signer(s numberedSigner) *certs.Certificate {
	if s.Key == 0 {
		return nil
	}
	return w.signers[s.Key][s.By]
}

func (w *walkCertificates) signerSet(s signerNumbers) set {
	var out set
	for _, c := range s.list() {
		out = append(out, w.signer(c).Cert)
	}
	return out
}

func numberedSignerOf(c *certs.Certificate) numberedSigner {
	if c == nil {
		return numberedSigner{}
	}
	return numberedSigner{numberOf(c.Cert.Subject.CommonName), numberOf(c.Cert.Issuer.CommonName)}
}

func signerNumbersOf(s set) signerNumbers {
	var out signerNumbers
	for _, c := range s {
		out |= oneSigner(numberedSigner{numberOf(c.Subject.CommonName), numberOf(c.Issuer.CommonName)})
	}
	return out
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

func (w *walkCertificates) record(s clientWalk) record {
	rec := record{revoke: s.Revoke, authority: authority{replaced: w.roots(s.CA.Replaced)}}
	if s.CA.Own != 0 {
		own := w.cas[s.CA.Own]
		rec.own = &certs.Certificate{Cert: own.Cert, Key: own.Key, Links: w.chain(s.CA.leaf())}
	}
	if s.Revoke {
		rec.grace = new(int64(3600))
		if s.AtOnce {
			rec.grace = new(int64(0))
		}
	}
	if s.Since {
		rec.since = w.base
	}
	return rec
}

func (w *walkCertificates) now(s clientWalk) time.Time {
	switch {
	case s.ClockBehind:
		return w.base.Add(-30 * time.Minute)
	case s.Grace:
		return w.base.Add(30 * time.Minute)
	}
	return w.base.Add(2 * time.Hour)
}

func wishOf(revoke, atOnce, word bool) *wish {
	q := &wish{revoke: revoke, replace: word, replaceAtOnce: word && revoke && atOnce}
	if revoke {
		q.grace = new(int64(3600))
		if atOnce {
			q.grace = new(int64(0))
		}
	}
	return q
}

func (s clientWalk) taken() bool { return s.API[0] == s.Bundle && s.API[1] == s.Bundle }

func (s clientWalk) signed() bool {
	return s.CA.Own != 0 && s.Signer.Current.By == s.CA.Own && s.Manager == s.Signer.Current
}

func (s clientWalk) shown() bool {
	return s.CA.Own != 0 && s.Kubeconfig[0] == s.CA.Own && s.Client == s.Kubeconfig
}

func (s clientWalk) bare() bool {
	return s.Signer == (numberedSecret{}) && s.Bundle == (numberedBundle{})
}

func (s clientWalk) word() bool { return s.bare() && s.Revoke && s.AtOnce && !s.Since }

func (s clientWalk) every() uint8 { return uint8(uint(1)<<(s.Keys+1) - 1<<1) }

func (s clientWalk) prepared() bool {
	return s.Asked && s.AskRevoke && s.Old != 0 && s.CA.Replaced != 0 && s.Since && s.signed()
}

func (s clientWalk) meant() uint8 {
	if s.CA.Own == s.Middle.Own {
		return s.OldKeys | s.MiddleKeys
	}
	return s.OldKeys
}

func (s clientWalk) next() clientWalk {
	s.Asked, s.AskRevoke, s.AskAtOnce, s.AskWord = s.Wait, s.WaitRevoke, s.WaitZero, s.WaitWord
	s.Wait, s.WaitRevoke, s.WaitZero, s.WaitWord, s.Deleted = false, false, false, false, false
	s.Old, s.OldKeys, s.EndKeys, s.Told = 0, 0, 0, [2]int8{}
	return s
}

func (w *walkCertificates) counted(s clientWalk) record {
	return w.record(s).beside(w.roots(s.Bundle.CAs))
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
	told := w.roots(s.Bundle.CAs)
	facts := clientFacts{open: s.Asked && s.Old != 0 && !s.Deleted, bare: s.bare(), signed: s.signed() && !s.ClockBehind, shown: s.shown() && !s.ClockBehind}
	rec := w.record(s)
	var q *wish
	switch {
	case s.Asked && s.Old == 0:
		q = wishOf(s.AskRevoke, s.AskAtOnce, s.AskWord)
	case s.Wait:
		q = wishOf(s.WaitRevoke, s.WaitZero, s.WaitWord)
	}
	if q != nil {
		rec.lower(q.grace)
	}
	if q.blind(told) {
		q = nil
	}
	lowered := s.Revoke && !s.AtOnce && *rec.grace == 0
	next, err := rec.clientStep(told, q, facts, w.now(s), func(there set) (*certs.Certificate, error) {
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
		if lost := rec.beside(told).own == nil; lost && !q.replace || !lost && s.bare() && !q.replaceAtOnce {
			w.t.Fatalf("what is lost is replaced, and no object says Replace: %+v", s)
		}
		t := s
		var before caNumbers
		var keys uint8
		if s.Old != 0 {
			before, keys = s.Old, s.EndKeys
			t = t.next()
		}
		t.Astray = s.Astray || numberedCAOf(rec.beside(told).authority).Own == 0 && s.Bundle.CAs == 0
		t.Unsigned = s.Unsigned || t.Astray
		t.CAs++
		t.CA, t.Revoke, t.AtOnce, t.Since, t.Grace = ca, next.revoke, next.revoke && *next.grace == 0, false, next.revoke && *next.grace > 0
		if t.Revoke && t.AtOnce && (s.bare() && q.replaceAtOnce || ca.Replaced == 0) {
			t.Ended = s.every()
		}
		t.Middle, t.MiddleRevoke, t.MiddleAtOnce, t.MiddleSince = t.CA, t.Revoke, t.AtOnce, false
		t.Old = before | ca.Replaced | 1
		for _, c := range (s.Bundle.Signers | oneSigner(s.Signer.Current) | oneSigner(s.Signer.Next) | s.Signer.Replaced).list() {
			t.OldKeys |= 1 << c.Key
		}
		t.EndKeys, t.MiddleKeys = keys, 0
		if t.Revoke {
			t.EndKeys, t.MiddleKeys = keys|t.OldKeys, t.OldKeys
		}
		return &clientStep{fmt.Sprintf("write the client CA %+v, revoke %t, at once %t", t.CA, t.Revoke, t.AtOnce), t}
	}
	if ca.Own == 0 {
		return nil
	}
	if since := !next.since.IsZero(); ca != s.CA || since != s.Since || lowered {
		t := s
		t.CA, t.Since = ca, since
		if lowered {
			t.AtOnce, t.Grace = true, false
			t.Ended |= s.meant()
		}
		if ca.Replaced == 0 && s.CA.Replaced != 0 && s.Revoke && since && !t.Grace && s.signed() && s.shown() {
			t.Ended |= s.meant()
		}
		if since && !s.Since && s.CA == s.Middle {
			t.MiddleSince = true
		}
		return &clientStep{fmt.Sprintf("write the client CA's record: %+v, since %t", ca, since), t}
	}
	now := w.now(s)
	if s.Due {
		now = w.base.Add(300 * 24 * time.Hour)
	}
	keys := s.Keys
	held := signers{current: w.signer(s.Signer.Current), next: w.signer(s.Signer.Next), replaced: w.signerSet(s.Signer.Replaced)}
	made, err := held.step(next, w.signerSet(s.Bundle.Signers), s.taken() && !s.ClockBehind, now, func(there set) (*certs.Certificate, error) {
		keys++
		if there.youngerThan(w.signers[keys][1].Cert) {
			return nil, fmt.Errorf("signer %d is no younger than those there", keys)
		}
		return w.signers[keys][s.CA.Own], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	signer := numberedSecret{numberedSignerOf(made.current), numberedSignerOf(made.next), signerNumbersOf(made.replaced)}
	bundle := numberedBundle{CAs: s.CA.trusted(), Signers: signerNumbersOf(made.all())}
	waits := s.bare() && next.needsSigners()
	switch {
	case signer != s.Signer && !waits:
		t := s
		t.Signer, t.Keys = signer, keys
		if signer.Current != s.Signer.Current && signer.Current == s.Signer.Next {
			t.Due = false
		}
		if s.word() {
			t.Ended = s.every()
		}
		return &clientStep{fmt.Sprintf("write the signer: %v, next %v, replaced %v", signer.Current, signer.Next, signer.Replaced.list()), t}
	case bundle != s.Bundle && !waits:
		t := s
		t.Bundle = bundle
		if s.Bundle == (numberedBundle{}) || s.Bundle.CAs&^bundle.CAs != 0 || s.Bundle.Signers&^bundle.Signers != 0 {
			t.Streams = [2]bool{true, true}
		}
		return &clientStep{fmt.Sprintf("write the bundle: CAs %b, signers %v", bundle.CAs, bundle.Signers.list()), t}
	case (s.Kubeconfig == (numberedLeaf{}) || !waits && !next.stays(w.shown(s.Kubeconfig), told, s.taken() && !s.ClockBehind, now)) && s.Kubeconfig != s.CA.leaf():
		t := s
		t.Kubeconfig = s.CA.leaf()
		t.Astray = s.Astray || !next.signs(told, s.taken(), now)
		return &clientStep{fmt.Sprintf("write the kubeconfigs of %v", t.Kubeconfig), t}
	}
	return nil
}

func (s clientWalk) over() bool {
	return s.Asked && s.Old != 0 && s.CA.Own != 0 && s.CA.Replaced == 0 && s.Bundle.CAs == s.CA.trusted() && s.taken() && !s.Streams[0] && !s.Streams[1]
}

func (w *walkCertificates) parties() int {
	if w.together {
		return 1
	}
	return 2
}

func (w *walkCertificates) steps(s clientWalk) []clientStep {
	var out []clientStep
	add := func(what string, change func(*clientWalk)) {
		t := s
		change(&t)
		if w.together {
			t.API[1], t.Streams[1], t.Nodes[1] = t.API[0], t.Streams[0], t.Nodes[0]
		}
		out = append(out, clientStep{what, t})
	}
	written := w.run(s)
	if written != nil {
		out = append(out, *written)
	}
	if s.ClockBehind {
		add("the operator's clock comes to the time of the others", func(t *clientWalk) { t.ClockBehind = false })
	}
	if s.Since && s.Grace {
		add("the grace is over", func(t *clientWalk) { t.Grace = false; t.Ended |= s.meant() })
	}
	if s.over() && written == nil && !s.Grace {
		add("the rotation is over", func(t *clientWalk) {
			t.Past |= s.Old &^ 1
			t.PastKeys |= s.EndKeys
			*t = t.next()
		})
	}
	for i := range s.API[:w.parties()] {
		if s.API[i] != s.Bundle && s.Bundle != (numberedBundle{}) {
			add(fmt.Sprintf("API server %d takes the bundle", i), func(t *clientWalk) { t.API[i] = s.Bundle })
		}
		if s.Streams[i] && s.API[i] == s.Bundle {
			add(fmt.Sprintf("API server %d restarts", i), func(t *clientWalk) { t.Streams[i] = false })
		}
	}
	if s.Kubeconfig != (numberedLeaf{}) && s.Client != s.Kubeconfig {
		add("the clients take their kubeconfigs", func(t *clientWalk) { t.Client = s.Kubeconfig })
	}
	if s.Signer.Current.Key != 0 && s.Manager != s.Signer.Current {
		add(fmt.Sprintf("the controller manager takes signer %v", s.Signer.Current), func(t *clientWalk) { t.Manager = s.Signer.Current })
	}
	for i, k := range s.Nodes[:w.parties()] {
		if k != s.Manager.Key && (s.API[0].Signers.key(k) || s.API[1].Signers.key(k)) {
			add(fmt.Sprintf("node %d gets a certificate of signer key %d", i, s.Manager.Key), func(t *clientWalk) { t.Nodes[i] = s.Manager.Key })
		}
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
	another := func(revoke, atOnce bool) func(*clientWalk) {
		return func(t *clientWalk) {
			t.Wait, t.WaitRevoke, t.WaitZero, t.WaitWord = true, revoke, atOnce, true
			*t = t.next()
		}
	}
	switch {
	case !s.Asked:
		add("k", "A ROTATION, Keep", func(t *clientWalk) { t.Asked = true })
		add("r", "A ROTATION, Revoke with a grace", func(t *clientWalk) { t.Asked, t.AskRevoke, t.AskAtOnce = true, true, false })
		add("R", "A ROTATION, Revoke with 0", func(t *clientWalk) { t.Asked, t.AskRevoke, t.AskAtOnce = true, true, true })
	case s.Old != 0 && w.counted(s).own == nil:
		add("n", "ANOTHER OBJECT, Keep, that says Replace", another(false, false))
		add("v", "ANOTHER OBJECT, Revoke with a grace, that says Replace", another(true, false))
		add("V", "ANOTHER OBJECT, Revoke with 0, that says Replace", another(true, true))
	case s.Old != 0 && s.bare():
		add("V", "ANOTHER OBJECT, Revoke with 0, that says Replace, for the signer and the bundle", another(true, true))
	case s.Old != 0:
		if !s.Wait {
			add("n", "ANOTHER OBJECT, Keep", func(t *clientWalk) { t.Wait = true })
		}
		if !s.WaitRevoke {
			add("v", "ANOTHER OBJECT, Revoke with a grace", func(t *clientWalk) { t.Wait, t.WaitRevoke = true, true })
		}
		if !s.WaitZero {
			add("V", "ANOTHER OBJECT, Revoke with 0", func(t *clientWalk) { t.Wait, t.WaitRevoke, t.WaitZero = true, true, true })
		}
		if !s.Deleted {
			for _, revoke := range []bool{false, true} {
				add("e", fmt.Sprintf("ANOTHER OBJECT, Revoke with 0: %t, AND THE ONE BEFORE IT IS DELETED", revoke), func(t *clientWalk) {
					t.Wait, t.WaitRevoke, t.WaitZero, t.Deleted = true, s.WaitRevoke || revoke, s.WaitZero || revoke, true
				})
			}
		}
	}
	switch {
	case s.Asked && s.Old == 0 && !s.AskWord:
		add("w", "THE OBJECT SAYS REPLACE", func(t *clientWalk) { t.AskWord = true })
	case s.Wait && !s.WaitWord:
		add("w", "THE ONE THAT WAITS SAYS REPLACE", func(t *clientWalk) { t.WaitWord = true })
	}
	if s.prepared() {
		for i := range s.Nodes[:w.parties()] {
			add("j", fmt.Sprintf("NODE %d JOINS AGAIN, since the object says Prepared: signer key %d", i, s.Manager.Key), func(t *clientWalk) { t.Nodes[i], t.Told[i] = s.Manager.Key, s.Manager.Key })
		}
	}
	if !s.ClockBehind {
		add("t", "AN OPERATOR WHOSE CLOCK IS BEHIND TAKES OVER", func(t *clientWalk) { t.ClockBehind = true })
	}
	if s.CA.Own != 0 {
		add("c", "THE CA'S SECRET is lost", func(t *clientWalk) {
			t.CA, t.Revoke, t.AtOnce, t.Since, t.Grace = numberedCA{}, false, false, false, false
		})
	} else {
		add("o", "THE FIRST COPY of the CA's Secret comes back", func(t *clientWalk) { *t = t.next(); t.CA, t.Unsigned = numberedCA{Own: 1}, true })
		if s.Middle.Own != 0 {
			add("m", "THE COPY FROM THE MIDDLE of the last rotation comes back", func(t *clientWalk) {
				t.CA, t.Revoke, t.AtOnce, t.Since, t.Unsigned = s.Middle, s.MiddleRevoke, s.MiddleAtOnce, s.MiddleSince, true
				t.Grace = s.MiddleRevoke && !s.MiddleAtOnce
			})
		}
	}
	if s.Signer != (numberedSecret{}) {
		add("s", "THE SIGNER'S SECRET is lost", func(t *clientWalk) { t.Signer, t.Unsigned = numberedSecret{}, true })
	} else {
		add("g", "THE FIRST COPY of the signer's Secret comes back", func(t *clientWalk) { t.Signer = numberedSecret{Current: numberedSigner{1, 1}} })
	}
	if s.Bundle != (numberedBundle{}) {
		add("b", "THE BUNDLE is lost", func(t *clientWalk) { t.Bundle = numberedBundle{} })
	} else {
		add("x", "THE BUNDLE comes back from API server 0, which runs", func(t *clientWalk) { t.Bundle = s.API[0] })
	}
	if first := (numberedBundle{1 << 1, oneSigner(numberedSigner{1, 1})}); s.Bundle != first {
		add("p", "THE FIRST COPY of the bundle is put over it", func(t *clientWalk) { t.Bundle, t.Behind = first, true })
	}
	if s.Kubeconfig != (numberedLeaf{}) {
		add("f", "THE KUBECONFIGS are lost", func(t *clientWalk) { t.Kubeconfig = numberedLeaf{} })
	}
	if !s.Due && s.Signer.Current.Key != 0 {
		add("d", "THE SIGNER is due", func(t *clientWalk) { t.Due = true })
	}
	return w.settled(out)
}

func (w *walkCertificates) broken(s clientWalk, blind bool) string {
	for i, a := range s.API {
		if back := a.CAs & s.Past; back != 0 && !blind {
			return fmt.Sprintf("API server %d trusts CAs %b again, which a finished rotation has taken away", i, back)
		}
		for _, c := range a.Signers.list() {
			if s.PastKeys&(1<<c.Key) != 0 && !blind {
				return fmt.Sprintf("API server %d trusts signer key %d again, which a finished Revoke has taken away", i, c.Key)
			}
		}
	}
	if s.Behind {
		return ""
	}
	if s.Signer.Current.Key == 0 && !s.Unsigned {
		return "a controller manager that starts finds no signer"
	}
	revoked := func(k int8) bool { return s.Ended&(1<<k) != 0 }
	for i, a := range s.API {
		for n, k := range s.Nodes {
			if s.Told[n] == k && !a.Signers.key(k) {
				return fmt.Sprintf("API server %d refuses node %d of signer key %d, which joined again when the object said Prepared", i, n, k)
			}
			if !a.Signers.key(k) && !revoked(k) {
				return fmt.Sprintf("API server %d with signers %v refuses node %d of signer key %d", i, a.Signers.list(), n, k)
			}
		}
		if !w.accepts(a.CAs, s.Client) && !s.Astray {
			return fmt.Sprintf("API server %d with CAs %b refuses Lodia with %v", i, a.CAs, s.Client)
		}
		if !a.Signers.key(s.Manager.Key) && !revoked(s.Manager.Key) {
			return fmt.Sprintf("API server %d with signers %v refuses what the controller manager signs now, by %v", i, a.Signers.list(), s.Manager)
		}
		if !s.over() {
			continue
		}
		if a.CAs&s.Old != 0 {
			return fmt.Sprintf("over, and API server %d still trusts CAs %b", i, a.CAs&s.Old)
		}
		for _, c := range a.Signers.list() {
			if s.Old.has(c.By) || s.EndKeys&(1<<c.Key) != 0 {
				return fmt.Sprintf("over, and API server %d still trusts signer %v", i, c)
			}
		}
	}
	return ""
}

func (w *walkCertificates) settled(steps []clientStep) []clientStep {
	for i := range steps {
		s := &steps[i].to
		astray := false
		for _, roots := range []caNumbers{s.CA.trusted(), s.API[0].CAs, s.API[1].CAs} {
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
	says, revoke, atOnce := s.WaitWord, s.WaitRevoke, s.WaitZero
	if s.Old == 0 {
		says, revoke, atOnce = s.AskWord, s.AskRevoke, s.AskAtOnce
	}
	switch {
	case says && (lost && (!revoke || atOnce || s.Bundle.CAs != 0) || s.bare() && atOnce):
		return "at rest, though an object says Replace"
	case s.word() && !lost:
		return "at rest, though a Revoke of 0 is there for the lost signer and bundle"
	case !lost && s.Kubeconfig != (numberedLeaf{}) && (!w.accepts(s.API[0].CAs, s.Client) || !w.accepts(s.API[1].CAs, s.Client)):
		return "at rest, a running API server refuses Lodia"
	case s.bare(), s.CA.Own == 0 && s.Bundle.CAs == 0:
	case s.Astray && !lost:
		return "at rest, Lodia is refused"
	case lost && s.CA.Own != 0 && s.CA.Own == s.CAs:
		return "at rest, the newest CA counts as an old copy"
	case lost, s.Asked && s.AskRevoke && !s.AskAtOnce && s.Bundle == (numberedBundle{}), s.CA.Replaced == 0 && !s.Asked:
	default:
		return fmt.Sprintf("stuck: %+v", s)
	}
	return ""
}

func TestNoOrderOfEventsHasTheClientCAOrItsSignerRefuseWhoIsToBeLetIn(t *testing.T) {
	t.Parallel()
	w := newWalkCertificates(t)
	for _, c := range []struct {
		name, asked, kinds string
		events             int8
		together           bool
	}{
		{"one rotation", "", "krR", 1, false},
		{"the signer's renewal", "", "dt", 2, false},
		{"rotations, and what is lost", "", "krRnvVejcsbxfdw", 2, false},
		{"old copies, with the bundle there", "", "krRnvVejcomsgfdw", 2, false},
		{"an old copy of the bundle", "", "krRnvVejcfpd", 2, false},
		{"an operator whose clock is behind", "", "krRnvVet", 2, false},
		{"copies of the client CA", "", "kcow", 3, true},
		{"a copy of a signer that a Revoke took away", "R", "ksg", 3, true},
		{"the signer and the bundle lost together", "k", "Vsbxw", 3, true},
		{"the client CA and the bundle lost together", "", "krRcbw", 3, true},
		{"all three lost together, and a Keep", "k", "csbw", 4, true},
		{"all three lost together, and a Revoke of 0", "R", "csbw", 4, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			first := numberedSigner{1, 1}
			bundle := numberedBundle{1 << 1, oneSigner(first)}
			begin := clientWalk{
				CA: numberedCA{Own: 1}, Signer: numberedSecret{Current: first}, Bundle: bundle, Kubeconfig: numberedLeaf{1},
				API: [2]numberedBundle{bundle, bundle}, Client: numberedLeaf{1}, Manager: first, Nodes: [2]int8{1, 1}, CAs: 1, Keys: 1, Left: c.events,
				Asked: c.asked != "", AskRevoke: c.asked == "R", AskAtOnce: c.asked == "R",
			}
			blind := strings.ContainsAny(c.kinds, "bp")
			w.t, w.together = t, c.together
			walk(t, begin, walkSpace[clientWalk]{
				steps:  w.steps,
				events: func(s clientWalk) []clientStep { return w.events(s, c.kinds) },
				broken: func(s clientWalk) string { return w.broken(s, blind) },
				rest:   func(s clientWalk) string { return w.rest(s, blind) },
				cut:    func(s clientWalk) bool { return s.CAs >= walkCAs-1 && s.Asked && s.Old == 0 || s.Keys >= walkKeys-1 },
			})
		})
	}
}
