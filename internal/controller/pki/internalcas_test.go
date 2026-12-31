// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

func TestTheRecordOfAnInternalCAGoesAStepOnly(t *testing.T) {
	cas, records := rotatedCAs(t, 2)
	next, err := certs.NewCA("front-proxy-ca@3", time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	under, atRest := records[1], records[1].drop()
	asked := &wish{uids: []types.UID{"rotate"}}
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
		{"a rotation begins for a lost CA", authority{}, atRest.trusted(), asked, false, false, next, atRest.trusted(), true},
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

func TestMembersAreApartWhereOneThatHasRestartedAndOneThatHasNotRefuseEachOther(t *testing.T) {
	cas, records := rotatedCAs(t, 2)
	linked := records[1]
	unlinked := authority{own: cas[1], replaced: linked.replaced}
	now := time.Now()
	generation := func(roots set, signer *certs.Certificate, lifetime time.Duration) etcdGeneration {
		leaf, err := signer.Issue(certs.Profile{CommonName: "dev-etcd", Usages: serverClientAuth}, now, lifetime)
		if err != nil {
			t.Fatal(err)
		}
		return etcdGeneration{number: 1, roots: roots, leaves: []*certs.Certificate{leaf}, full: true, whole: true}
	}
	old := generation(linked.replaced, cas[0], 24*time.Hour)
	for _, c := range []struct {
		name    string
		rec     authority
		signer  *certs.Certificate
		members contract.EtcdMembers
		older   []etcdGeneration
		at      time.Time
		want    bool
	}{
		{"every member has restarted", unlinked, cas[1], contract.EtcdMembers{Generation: 2, Ready: true}, []etcdGeneration{old}, now, false},
		{"the new CA has a link", linked, linked.own, contract.EtcdMembers{Generation: 2}, []etcdGeneration{old}, now, false},
		{"the new CA has none", unlinked, cas[1], contract.EtcdMembers{Generation: 2}, []etcdGeneration{old}, now, true},
		{"it has none, and has not signed yet", unlinked, cas[0], contract.EtcdMembers{Generation: 2}, []etcdGeneration{old}, now, false},
		{"it has none, and every member trusts it", unlinked, cas[1], contract.EtcdMembers{Generation: 2}, []etcdGeneration{generation(unlinked.trusted(), cas[0], 24*time.Hour)}, now, false},
		{"what the members show has ended", linked, linked.own, contract.EtcdMembers{Generation: 2}, []etcdGeneration{old}, now.Add(25 * time.Hour), true},
		{"the generations before are lost", unlinked, cas[1], contract.EtcdMembers{Generation: 2}, nil, now, true},
		{"the generations before are lost, and the new CA has a link", linked, linked.own, contract.EtcdMembers{Generation: 2}, nil, now, false},
		{"the generation before is lost, and the new CA has not signed yet", unlinked, cas[0], contract.EtcdMembers{Generation: 2}, nil, now, false},
		{"the generation before is lost, and the CA that has signed has a link", authority{own: cas[2], replaced: linked.trusted()}, linked.own, contract.EtcdMembers{Generation: 2}, nil, now, false},
		{"the generation before is lost, and the CA with it", authority{}, cas[0], contract.EtcdMembers{Generation: 2}, nil, now, false},
		{"there has been no other", authority{own: cas[1]}, cas[1], contract.EtcdMembers{Generation: 2}, nil, now, false},
		{"the new CA has none, and the one before lacks its leaves", unlinked, cas[1], contract.EtcdMembers{Generation: 2}, []etcdGeneration{{number: 1, roots: old.roots}}, now, true},
		{"every member trusts it, and the one before lacks its leaves", unlinked, cas[1], contract.EtcdMembers{Generation: 2}, []etcdGeneration{{number: 1, roots: unlinked.trusted()}}, now, false},
	} {
		newest := generation(c.rec.trusted(), c.signer, 48*time.Hour)
		newest.number = 2
		if got := (record{authority: c.rec}).etcdApart(etcdFacts{members: c.members, known: append([]etcdGeneration{newest}, c.older...), newest: newest}, c.at); got != c.want {
			t.Errorf("%s: the members refuse each other: %t, want %t", c.name, got, c.want)
		}
	}
	if (record{authority: unlinked}).etcdApart(etcdFacts{members: contract.EtcdMembers{Generation: 1}, known: []etcdGeneration{{number: 1, roots: old.roots}}}, now) {
		t.Error("the members refuse each other although there is no other generation that one could restart for")
	}
}
