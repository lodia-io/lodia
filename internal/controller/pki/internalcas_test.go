// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/certs"
)

func TestTheRecordOfAnInternalCAGoesAStepOnly(t *testing.T) {
	cas, records := rotatedCAs(t, 2)
	next, err := certs.NewCA("front-proxy-ca@3", time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	under, atRest := records[1], records[1].drop()
	asked, word := &wish{uids: []types.UID{"rotate"}}, &wish{uids: []types.UID{"rotate"}, replace: true}
	old := set{cas[0].Cert}
	for _, c := range []struct {
		name        string
		rec         authority
		told        set
		w           *wish
		first, gone bool
		own         *certs.Certificate
		replaced    set
		asked       bool
	}{
		{"nothing is asked", atRest, atRest.trusted(), nil, false, true, cas[1], nil, false},
		{"a rotation begins", atRest, atRest.trusted(), asked, false, true, next, atRest.trusted(), true},
		{"an object asks for a lost CA without the word", authority{}, atRest.trusted(), asked, false, false, nil, nil, false},
		{"an object asks for a lost CA with the word", authority{}, atRest.trusted(), word, false, false, next, atRest.trusted(), true},
		{"a CA is lost, and nobody asked", authority{}, atRest.trusted(), nil, false, false, nil, nil, false},
		{"a rotation begins before the first Etcd", under, under.trusted(), asked, true, false, next, nil, true},
		{"nothing is asked before the first Etcd", atRest, nil, nil, true, false, cas[1], nil, false},
		{"another waits for the one under way", under, under.trusted(), asked, false, false, cas[1], old, false},
		{"somebody shows the old CA's", under, under.trusted(), nil, false, false, cas[1], old, false},
		{"nobody shows the old CA's", under, under.trusted(), nil, false, true, cas[1], nil, false},
		{"nobody shows the old CA's, and the bundle is behind", under, old, nil, false, true, cas[1], old, false},
		{"the bundle has yet to lose the old CA", atRest, under.trusted(), nil, false, true, cas[1], nil, false},
		{"an old bundle has come back, and with it an old certificate", atRest, under.trusted(), nil, false, false, cas[1], old, false},
		{"an old copy of the record beside a younger CA", atRest, set{cas[2].Cert}, nil, false, true, nil, nil, false},
	} {
		got, err := record{authority: c.rec}.internalStep(c.told, c.w, internalFacts{first: c.first, gone: c.gone}, func(set) (*certs.Certificate, error) { return next, nil })
		if err != nil {
			t.Fatal(err)
		}
		if (got.own == nil) != (c.own == nil) || c.own != nil && !got.own.Cert.Equal(c.own.Cert) {
			t.Errorf("%s: the record has another CA than it should", c.name)
		}
		if !got.replaced.same(c.replaced) {
			t.Errorf("%s: the record replaces %d CAs, want %d", c.name, len(got.replaced), len(c.replaced))
		}
		if (len(got.uids) > 0) != c.asked {
			t.Errorf("%s: the record names %v", c.name, got.uids)
		}
	}
}

func TestABundleGetsANewTimeWithEveryChangeButACAThatHasALink(t *testing.T) {
	cas, records := rotatedCAs(t, 1)
	linked, now := records[1], time.Now()
	unlinked := authority{own: cas[1], replaced: linked.replaced}
	for _, c := range []struct {
		name   string
		rec    authority
		before set
		at     time.Time
		want   bool
	}{
		{"nothing changes", linked, linked.trusted(), now, false},
		{"a CA with a link comes", linked, linked.replaced, now, false},
		{"a CA without a link comes", unlinked, unlinked.replaced, now, true},
		{"a CA comes whose link has ended", linked, linked.replaced, now.Add(60 * 24 * time.Hour), true},
		{"the old CA leaves", linked.drop(), linked.trusted(), now, true},
		{"the old CA comes back", linked, set{cas[1].Cert}, now, true},
		{"the bundle was lost", linked.drop(), nil, now, true},
	} {
		if got := (record{authority: c.rec}).restarts(c.before, c.at); got != c.want {
			t.Errorf("%s: whoever has the bundle restarts: %t, want %t", c.name, got, c.want)
		}
	}
}
