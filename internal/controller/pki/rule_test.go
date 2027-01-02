// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"slices"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func rotatedCAs(t *testing.T, rotations int) ([]*certs.Certificate, []authority) {
	t.Helper()
	now := time.Now().Add(-time.Hour)
	var issued []*certs.Certificate
	var records []authority
	var rec authority
	for i := range rotations + 1 {
		ca, err := certs.NewCA("client-ca@"+strconv.Itoa(i), now.Add(time.Duration(i)*time.Second), 30*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if rec, err = rec.drop().rotate(ca, nil); err != nil {
			t.Fatal(err)
		}
		issued, records = append(issued, ca), append(records, rec)
	}
	return issued, records
}

func TestALeafLeadsToTheFourCAsBeforeItsOwn(t *testing.T) {
	t.Parallel()
	cas, records := rotatedCAs(t, 5)
	leaf, err := records[5].own.Issue(certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := certs.CertPEM(leaf.Cert, leaf.Links...)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	if leaf, err = certs.Parse(pem, key); err != nil {
		t.Fatal(err)
	}
	for i, ca := range cas {
		if err := certs.Verify(leaf.Cert, ca.Cert, time.Now(), leaf.Links...); (err == nil) != (i > 0) {
			t.Errorf("who trusts the CA of %d rotations ago takes the leaf: %t (%v), want %t", 5-i, err == nil, err, i > 0)
		}
	}
}

func TestACASignsOnceEverybodyAcceptsWhatItSigns(t *testing.T) {
	t.Parallel()
	cas, records := rotatedCAs(t, 1)
	linked, both, now := records[1], records[1].trusted(), time.Now()
	unlinked := authority{own: cas[1], replaced: linked.replaced}
	for _, c := range []struct {
		name  string
		ca    authority
		told  set
		taken bool
		at    time.Time
		want  bool
	}{
		{"nobody knows another", authority{own: cas[0]}, nil, false, now, true},
		{"a link leads to the one before", linked, linked.replaced, false, now, true},
		{"the one before has ended", linked, both, false, now.Add(60 * 24 * time.Hour), false},
		{"no link, and not everybody has the bundle", unlinked, both, false, now, false},
		{"no link, and everybody has the bundle", unlinked, both, true, now, true},
		{"no link, and everybody has a bundle without it", unlinked, unlinked.replaced, true, now, false},
	} {
		if got := c.ca.signs(c.told, c.taken, c.at); got != c.want {
			t.Errorf("%s: the CA signs: %t, want %t", c.name, got, c.want)
		}
	}
}

func TestACertificateStaysUntilTheNewOneIsAcceptedByWhoeverTrustsAnyCABefore(t *testing.T) {
	t.Parallel()
	cas, records := rotatedCAs(t, 1)
	now := time.Now()
	oldest, err := certs.NewCA("client-ca@oldest", now.Add(-2*time.Hour), 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	const ahead = 30 * time.Minute
	early, err := certs.NewCA("client-ca@early", now.Add(ahead), 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	linked := record{authority: records[1]}
	behind := linked.counted(set{oldest.Cert}, false)
	unlinked := func(before *certs.Certificate) record {
		return record{authority: authority{own: cas[1], replaced: set{before.Cert}}}
	}
	for _, c := range []struct {
		name  string
		rec   record
		ca    *certs.Certificate
		ahead time.Duration
		told  set
		taken bool
		want  bool
	}{
		{"a link leads to the only one before", linked, cas[0], 0, linked.replaced, false, false},
		{"no link leads to the one that the others trust", behind, oldest, 0, set{oldest.Cert}, false, true},
		{"the others trust all of them", behind, oldest, 0, behind.trusted(), true, false},
		{"it was made by a clock that was ahead", unlinked(oldest), oldest, ahead, set{oldest.Cert}, false, true},
		{"its CA was made by a clock that was ahead", unlinked(early), early, 0, set{early.Cert}, false, true},
	} {
		stored, err := c.ca.Issue(certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}, now.Add(c.ahead), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if got := c.rec.stays(stored, c.told, c.taken, now); got != c.want {
			t.Errorf("%s: the stored certificate stays: %t, want %t", c.name, got, c.want)
		}
	}
}

func TestAGraceOnlyFallsAndOnlyWhileTheRotationIsUnderWay(t *testing.T) {
	t.Parallel()
	_, records := rotatedCAs(t, 1)
	hour, minute := new(int64(3600)), new(int64(60))
	for _, c := range []struct {
		name               string
		rec                authority
		stored, named, get *int64
	}{
		{"an object names a shorter one", records[1], hour, minute, minute},
		{"an object names a longer one", records[1], minute, hour, minute},
		{"no object is left", records[1], hour, nil, hour},
		{"nothing waits for one", records[1], nil, minute, nil},
		{"the rotation is over", records[1].drop(), hour, minute, hour},
	} {
		rec := record{authority: c.rec, grace: c.stored}
		if rec.lower(c.named); rec.grace != c.get {
			t.Errorf("%s: the grace is not the one that counts", c.name)
		}
	}
}

func tenantTold(t *testing.T, trusted set) *tenant {
	t.Helper()
	tn := newTenant(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}, time.Now())
	if len(trusted) > 0 {
		pem, err := certs.Bundle(trusted...)
		if err != nil {
			t.Fatal(err)
		}
		tn.existing["dev-client-ca"] = &corev1.Secret{Data: map[string][]byte{lodiav1alpha1.CACertKey: pem}}
	}
	return tn
}

func (t *tenant) holds(test *testing.T, name string, rec record) {
	test.Helper()
	if rec.own == nil {
		return
	}
	content, err := rec.content()
	if err != nil {
		test.Fatal(err)
	}
	t.existing[name] = &corev1.Secret{Data: content}
}

func signerRotation(uid types.UID, grace *int64) lodiav1alpha1.CredentialRotation {
	return lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{UID: uid}, Spec: lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"}, Credential: lodiav1alpha1.RotationCredentialKubeletSigner, GracePeriodSeconds: grace}}
}

func TestTheGraceThatObjectsAskForTogether(t *testing.T) {
	t.Parallel()
	const day int64 = 24 * 60 * 60
	signer, err := certs.NewCA(signerSubject+"@1", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	unnamed, twoDays, week, none := signerRotation("unnamed", nil), signerRotation("two-days", new(2*day)), signerRotation("week", new(7*day)), signerRotation("none", new(int64(0)))
	for _, c := range []struct {
		name    string
		objects walkedObjects
		open    []types.UID
		next    int64
		lowest  *int64
	}{
		{"one of two days beside one of a week", walkedObjects{week, twoDays}, nil, 2 * day, nil},
		{"one that names no grace", walkedObjects{unnamed}, nil, 30 * day, nil},
		{"one of two days beside one that names no grace", walkedObjects{unnamed, twoDays}, nil, 2 * day, nil},
		{"one of two days behind one under way that names no grace", walkedObjects{unnamed, twoDays}, []types.UID{"unnamed"}, 2 * day, new(30 * day)},
		{"one of 0 and one of two days behind one under way that names no grace", walkedObjects{unnamed, twoDays, none}, []types.UID{"unnamed"}, 0, new(int64(0))},
	} {
		tn := tenantTold(t, set{signer.Cert})
		tn.holds(t, "dev-kubelet-signer", record{authority: authority{own: signer}, uids: c.open})
		q, err := (&Part{Reader: c.objects}).readQueue(t.Context(), tn, rotatableOf(lodiav1alpha1.RotationCredentialKubeletSigner), c.objects)
		if err != nil {
			t.Fatal(err)
		}
		if *q.wish.grace != c.next {
			t.Errorf("%s: the grace is %ds, want %ds", c.name, *q.wish.grace, c.next)
		}
		if (q.lowest == nil) != (c.lowest == nil) || c.lowest != nil && *q.lowest != *c.lowest {
			t.Errorf("%s: the rotation under way is shortened by another grace than the named and the open ones", c.name)
		}
	}
}

func TestAnObjectOfTheRecordIsOpenUntilItIsCompletedOrRefused(t *testing.T) {
	t.Parallel()
	now := time.Now()
	_, records := rotatedCAs(t, 0)
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", CreationTimestamp: metav1.NewTime(now.Add(-time.Hour))}}
	for _, c := range []struct {
		name string
		says metav1.Condition
		age  time.Duration
		open bool
	}{
		{"nothing yet", metav1.Condition{}, time.Minute, true},
		{"Completing", waiting(lodiav1alpha1.ReasonCompleting, ""), time.Minute, true},
		{"Paused", waiting(lodiav1alpha1.ReasonPaused, ""), time.Minute, true},
		{"Completed", metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted}, time.Minute, false},
		{"PolicyNotEnforced", waiting(lodiav1alpha1.ReasonPolicyNotEnforced, ""), time.Minute, false},
		{"that it is older than its ControlPlane", waiting(lodiav1alpha1.ReasonControlPlaneNotFound, ""), 2 * time.Hour, false},
	} {
		o := lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "asked", UID: "asked", CreationTimestamp: metav1.NewTime(now.Add(-c.age))}, Spec: lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialClientCA}}
		c.says.Type = lodiav1alpha1.ConditionReady
		o.Status.Conditions = []metav1.Condition{c.says}
		tn := newTenant(cp, now)
		tn.holds(t, "dev-cakey-client", record{authority: records[0], uids: []types.UID{"asked"}})
		q, err := (&Part{}).readQueue(t.Context(), tn, rotatableOf(lodiav1alpha1.RotationCredentialClientCA), []lodiav1alpha1.CredentialRotation{o})
		if err != nil {
			t.Fatal(err)
		}
		if open := q.open == o.Name; open != c.open {
			t.Errorf("an object that says %s is open: %t, want %t", c.name, open, c.open)
		}
	}
}

func TestALostClientCAIsReplacedOnlyForAnObjectThatSaysReplace(t *testing.T) {
	t.Parallel()
	cas, records := rotatedCAs(t, 1)
	there, bundle := record{authority: records[0]}, set{cas[0].Cert}
	plain := lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{UID: "plain"}, Spec: lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"}, Credential: lodiav1alpha1.RotationCredentialClientCA}}
	replacing := plain
	replacing.UID, replacing.Spec.IfLost = "replacing", lodiav1alpha1.IfLostReplace
	for _, c := range []struct {
		name    string
		rec     record
		told    set
		open    bool
		objects walkedObjects
		serves  []types.UID
	}{
		{"nothing is lost", there, bundle, false, walkedObjects{plain}, []types.UID{"plain"}},
		{"nothing is lost, and an object of the rotation before is open", there, bundle, true, walkedObjects{plain, replacing}, nil},
		{"it is lost", record{}, bundle, false, walkedObjects{plain}, nil},
		{"it is lost, and one says Replace", record{}, bundle, false, walkedObjects{plain, replacing}, []types.UID{"plain", "replacing"}},
		{"it is lost with the bundle", record{}, nil, false, walkedObjects{plain}, nil},
		{"it is lost with the bundle, and one says Replace", record{}, nil, false, walkedObjects{replacing}, []types.UID{"replacing"}},
	} {
		tn := tenantTold(t, c.told)
		tn.holds(t, "dev-cakey-client", c.rec)
		q, err := (&Part{Reader: c.objects}).readQueue(t.Context(), tn, rotatableOf(lodiav1alpha1.RotationCredentialClientCA), c.objects)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.rec.beside(c.told).step(c.told, q.wish, c.open, false, func(there set) (*certs.Certificate, error) {
			if !there.same(c.rec.trusted().with(c.told...)) {
				t.Errorf("%s: the new CA is made younger than %d others, want all that are there", c.name, len(there))
			}
			return cas[1], nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if starts := got.own != nil && got.own.Cert.Equal(cas[1].Cert); starts != (c.serves != nil) || !slices.Equal(got.uids, c.serves) {
			t.Errorf("%s: a rotation starts: %t, for %v, want one for %v", c.name, starts, got.uids, c.serves)
		}
	}
}

func TestAKubeconfigKeepsACertificateWhoseLinkTheAPIServersAccept(t *testing.T) {
	t.Parallel()
	cas, records := rotatedCAs(t, 2)
	lodia := certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}
	stored, err := records[1].own.Issue(lodia, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	tn := tenantTold(t, set{cas[0].Cert})
	tn.client = record{authority: authority{own: cas[2], replaced: set{cas[0].Cert}}}
	if got, err := (&Part{LeafLifetime: time.Hour}).clientLeaf(tn, stored, lodia); err != nil || got != stored {
		t.Errorf("beside a client CA that no API server is told of yet the kubeconfig gets a certificate of %s (%v)", got.Cert.Issuer.CommonName, err)
	}
}

func TestAClockThatDiffersReplacesOnlyACertificateThatIsNotValidYet(t *testing.T) {
	t.Parallel()
	now := time.Now()
	serving := certs.Profile{CommonName: "kube-apiserver", Usages: clientAuth}
	for _, c := range []struct {
		name     string
		ca, leaf time.Duration
		good     bool
	}{
		{"by a clock that was ahead", -time.Hour, time.Hour, false},
		{"under a CA by a clock that was ahead", time.Hour, 0, true},
	} {
		ca, err := certs.NewCA("cluster-ca", now.Add(c.ca), 30*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := ca.Issue(serving, now.Add(c.leaf), 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if good := newTenant(&lodiav1alpha1.ControlPlane{}, now).current(leaf, ca, serving); good != c.good {
			t.Errorf("a certificate made %s is good: %t, want %t", c.name, good, c.good)
		}
	}
}

func TestTheKubeletSignerWithTime(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	now := time.Now().UTC().Truncate(time.Second)
	madeAs := func(name string, from time.Time, lifetime time.Duration) *certs.Certificate {
		t.Helper()
		c, err := certs.NewCA(signerSubject+"@"+name, from, lifetime)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	ended, due := madeAs("ended", now.Add(-9*day), 8*day), madeAs("due", now.Add(-7*day), 9*day)
	old, fresh, waits, next := madeAs("old", now.Add(-3*day), 9*day), madeAs("fresh", now.Add(-2*day), 9*day), madeAs("waits", now.Add(-day), 9*day), madeAs("next", now, 9*day)
	roots := func(cas ...*certs.Certificate) (out set) {
		for _, c := range cas {
			out = append(out, c.Cert)
		}
		return out
	}
	const hour, month = int64(3600), signerGrace
	within := 5 * time.Minute
	never, ago, signs := time.Time{}, now.Add(-time.Minute), now.Add(time.Second+within)
	holds := func(own, pair *certs.Certificate, grace int64, since time.Time, replaced ...*certs.Certificate) signer {
		return signer{record: record{authority: authority{own: own, replaced: roots(replaced...)}, grace: &grace, since: since}, pair: pair}
	}
	waiting := func(own, pair *certs.Certificate, grace int64, replaced ...*certs.Certificate) signer {
		return holds(own, pair, grace, never, replaced...)
	}
	asks := func(grace int64) *wish { return &wish{uids: []types.UID{"asked"}, grace: &grace} }
	facts := func(open, taken bool) signerFacts {
		return signerFacts{lentFacts: lentFacts{lives: signerGrace, open: open, taken: taken}, within: within}
	}
	taken, behind, open := facts(false, true), facts(false, false), facts(true, true)
	deserted := holds(waits, waits, month, ago, old)
	deserted.uids = []types.UID{"deleted"}
	for _, c := range []struct {
		name  string
		held  signer
		told  set
		wish  *wish
		facts signerFacts
		want  signer
	}{
		{"it is fresh", holds(fresh, fresh, month, ago), roots(fresh), nil, taken, holds(fresh, fresh, month, ago)},
		{"it is due", holds(due, due, month, ago), roots(due), nil, taken, waiting(next, due, month, due)},
		{"it is due, and an object of the rotation before is open", holds(due, due, hour, ago), roots(due), nil, open, holds(due, due, hour, ago)},
		{"it has ended", holds(ended, ended, month, ago), roots(ended), nil, taken, waiting(next, nil, month, ended)},
		{"the next one is in the bundle, and not yet everywhere", waiting(waits, due, month, due), roots(due, waits), nil, behind, waiting(waits, due, month, due)},
		{"every API server has the next one", waiting(waits, due, month, due), roots(due, waits), nil, taken, holds(waits, waits, month, signs, due)},
		{"it is lost", signer{}, roots(old, fresh), nil, taken, waiting(next, nil, month, old, fresh)},
		{"a copy from before the rotation under way", holds(old, old, month, ago), roots(old, fresh), nil, taken, holds(old, old, month, signs, fresh)},
		{"a copy from before the last rotation", holds(old, old, month, ago), roots(fresh), nil, taken, waiting(next, nil, month, fresh)},
		{"a rotation with an hour begins", holds(old, old, month, ago), roots(old), asks(hour), taken, waiting(next, old, hour, old)},
		{"an object waits while a renewal is under way", waiting(waits, old, month, old), roots(old, waits), asks(hour), behind, waiting(waits, old, month, old)},
		{"an object waits once the signer of a renewal signs", holds(waits, waits, month, ago, old), roots(old, waits), asks(hour), taken, waiting(next, waits, hour, old, waits)},
		{"an object waits while the rotation of a deleted one is under way", deserted, roots(old, waits), asks(hour), taken, deserted},
		{"within the grace", holds(waits, waits, hour, ago, old), roots(old, waits), nil, taken, holds(waits, waits, hour, ago, old)},
		{"the grace is over", holds(waits, waits, hour, now.Add(-time.Hour), old), roots(old, waits), nil, taken, holds(waits, waits, hour, now.Add(-time.Hour))},
		{"a rotation with 0 begins", holds(old, old, month, ago), roots(old), asks(0), taken, waiting(next, old, 0)},
		{"with 0, and the old one is in the bundle still", waiting(waits, old, 0), roots(old), nil, taken, waiting(waits, old, 0)},
		{"with 0, and an API server still trusts the old one", waiting(waits, old, 0), roots(waits), nil, behind, waiting(waits, old, 0)},
		{"with 0, and no API server trusts the old one", waiting(waits, old, 0), roots(waits), nil, taken, holds(waits, waits, 0, signs)},
		{"an object waits, and one of the rotation before is open", holds(fresh, fresh, hour, ago), roots(fresh), asks(hour), open, holds(fresh, fresh, hour, ago)},
		{"before the first Etcd", signer{}, nil, nil, signerFacts{lentFacts: lentFacts{lives: signerGrace}, first: true, within: within}, holds(next, next, month, signs)},
	} {
		t.Run(c.name, func(t *testing.T) {
			held := signer{record: c.held.beside(c.told), pair: c.held.pair}
			got, err := held.step(c.told, c.wish, c.facts, now, func(there set) (*certs.Certificate, error) {
				if !there.same(held.trusted().with(c.told...)) {
					t.Errorf("the next signer is made younger than %d others, want all that are there", len(there))
				}
				return next, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !got.own.Cert.Equal(c.want.own.Cert) || subject(got.pair) != subject(c.want.pair) || !got.replaced.same(c.want.replaced) {
				t.Errorf("%s is the newest, %s signs, and %d are replaced", subject(got.own), subject(got.pair), len(got.replaced))
			}
			if len(got.own.Links) > 0 {
				t.Error("it has a link, which no kubelet shows")
			}
			if *got.grace != *c.want.grace || !got.since.Equal(c.want.since) {
				t.Errorf("its grace is %ds since %s, want %ds since %s", *got.grace, got.since, *c.want.grace, c.want.since)
			}
		})
	}
}

func subject(c *certs.Certificate) string {
	if c == nil {
		return "nobody"
	}
	return c.Cert.Subject.CommonName
}

func TestTheRequestCAWithTime(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC().Truncate(time.Second)
	madeAt := func(at time.Time) *certs.Certificate {
		t.Helper()
		ca, err := certs.NewCA("kubeconfig-requests-ca@"+at.Format(time.RFC3339), at, 90*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return ca
	}
	const longest, hour = time.Duration(absentGrace) * time.Second, time.Hour
	past, due, oldest, old, current, next := madeAt(now.Add(-90*24*hour)), madeAt(now.Add(-70*24*hour)), madeAt(now.Add(-30*hour)), madeAt(now.Add(-longest)), madeAt(now.Add(-hour)), madeAt(now)
	roots := func(cas ...*certs.Certificate) (out set) {
		for _, c := range cas {
			out = append(out, c.Cert)
		}
		return out
	}
	rec := func(own *certs.Certificate, replaced set, grace time.Duration, since time.Time, uids ...types.UID) record {
		return record{authority: authority{own: own, replaced: replaced}, uids: uids, grace: new(int64(grace.Seconds())), since: since}
	}
	asked := func(grace time.Duration) *wish {
		return &wish{uids: []types.UID{"next"}, grace: new(int64(grace.Seconds()))}
	}
	never := time.Time{}
	none, open, taken := lentFacts{lives: absentGrace}, lentFacts{lives: absentGrace, open: true, taken: true}, lentFacts{lives: absentGrace, taken: true}
	for _, c := range []struct {
		name  string
		rec   record
		told  set
		wish  *wish
		facts lentFacts
		want  record
		links int
	}{
		{"it is at rest", rec(old, nil, 0, now, "asked"), roots(old), nil, none, rec(old, nil, 0, now, "asked"), 0},
		{"it is due", rec(due, nil, 0, now, "asked"), roots(due), nil, none, rec(next, roots(due), longest, never), 1},
		{"it is due, and an object of the rotation before is open", rec(due, nil, 0, now, "asked"), roots(due), nil, open, rec(due, nil, 0, now, "asked"), 0},
		{"it has ended, and an object of the rotation before is open", rec(past, nil, 0, now, "asked"), roots(past), nil, open, rec(next, roots(past), longest, never), 1},
		{"it is due while a rotation is under way", rec(due, roots(current), longest, now), roots(due, current), nil, none, rec(due, roots(current), longest, now), 0},
		{"an object waits while a renewal is under way", rec(current, roots(old), longest, now), roots(old, current), asked(hour), taken, rec(next, roots(old, current), hour, never, "next"), 1},
		{"an object waits, and not every API server has the one of the renewal", rec(current, roots(old), longest, now), roots(old, current), asked(hour), none, rec(current, roots(old), longest, now), 0},
		{"it is lost", record{}, roots(old, current), nil, none, rec(next, roots(old, current), longest, never), 0},
		{"it is lost while an object waits", record{}, roots(current), asked(hour), none, rec(next, roots(current), hour, never, "next"), 0},
		{"a grace of thirty days", rec(current, nil, 0, now), roots(current), asked(30 * 24 * hour), none, rec(next, roots(current), longest, never, "next"), 1},
		{"an object waits, and one of the rotation before is open", rec(current, nil, 0, now, "asked"), roots(current), asked(hour), open, rec(current, nil, 0, now, "asked"), 0},
		{"the bundle still has one that the last rotation ended", rec(current, nil, 0, now, "asked"), roots(old, current), asked(hour), none, rec(current, nil, 0, now, "asked"), 0},
		{"the bundle still has one that the last renewal ended", rec(current, nil, longest, now), roots(old, current), asked(hour), taken, rec(current, nil, longest, now), 0},
		{"a rotation under way", rec(current, roots(old), 2*hour, now.Add(-hour), "asked"), roots(old, current), asked(hour), none, rec(current, roots(old), 2*hour, now.Add(-hour), "asked"), 0},
		{"a grace that is over", rec(current, roots(old), hour, now.Add(-hour), "asked"), roots(old, current), nil, open, rec(current, nil, hour, now.Add(-hour), "asked"), 0},
		{"a grace that is over before every API server has the new one, to which no link leads", rec(current, roots(old), 0, now.Add(-hour), "asked"), roots(old, current), nil, lentFacts{lives: absentGrace, open: true}, rec(current, roots(old), 0, now.Add(-hour), "asked"), 0},
		{"a grace of 0 before the bundle has the new one", rec(current, roots(old), 0, now.Add(-hour), "asked"), roots(old), nil, open, rec(current, roots(old), 0, now.Add(-hour), "asked"), 0},
		{"two of them were lost", rec(current, roots(oldest, old), longest, now.Add(-hour)), roots(oldest, old, current), nil, taken, rec(current, roots(oldest, old), longest, now.Add(-hour)), 0},
		{"a copy from before the rotation under way", rec(old, nil, 0, now.Add(-hour), "asked"), roots(old, current), nil, none, rec(old, roots(current), longest, never), 0},
		{"a copy from before the last rotation", rec(old, nil, 0, now.Add(-hour), "asked"), roots(current), nil, none, rec(next, roots(current), longest, never), 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.rec.beside(c.told).lentStep(c.told, c.wish, c.facts, now, func(set) (*certs.Certificate, error) { return next, nil })
			if err != nil {
				t.Fatal(err)
			}
			if !got.own.Cert.Equal(c.want.own.Cert) || len(got.own.Links) != c.links || !got.replaced.same(c.want.replaced) {
				t.Errorf("the record holds %s with %d links beside %d others, want %s with %d beside %d", got.own.Cert.Subject.CommonName, len(got.own.Links), len(got.replaced), c.want.own.Cert.Subject.CommonName, c.links, len(c.want.replaced))
			}
			if !slices.Equal(got.uids, c.want.uids) || *got.grace != *c.want.grace || !got.since.Equal(c.want.since) {
				t.Errorf("it names %v with a grace of %ds since %s, want %v with %ds since %s", got.uids, *got.grace, got.since, c.want.uids, *c.want.grace, c.want.since)
			}
		})
	}
}

func TestARecordBesideWhatTheBundleTells(t *testing.T) {
	t.Parallel()
	_, records := rotatedCAs(t, 2)
	root := func(i int) set { return set{records[i].own.Cert} }
	asked := func(a authority) record {
		return record{authority: a, uids: []types.UID{"asked"}, grace: new(int64(3600)), since: time.Now()}
	}
	for _, c := range []struct {
		name          string
		rec           record
		told          set
		own           int
		replaced      set
		keepsRequests bool
	}{
		{"at rest", asked(records[1].drop()), root(1), 1, nil, true},
		{"a CA that the last write dropped is still told", asked(records[1].drop()), root(0).with(root(1)...), 1, nil, true},
		{"the last write dropped the older of two, and the bundle is behind", asked(authority{own: records[2].own, replaced: root(1)}), root(0).with(root(1)...).with(root(2)...), 2, root(1), true},
		{"the bundle has lost it before the record", asked(records[1]), root(1), 1, nil, true},
		{"the bundle is behind", asked(records[1].drop()), root(0), 1, root(0), true},
		{"the bundle is lost", asked(records[1]), nil, 1, root(0), true},
		{"a copy from before the rotation under way", asked(records[1].drop()), root(1).with(root(2)...), 1, root(2), false},
		{"that copy once a pass has named the younger CA in it", asked(authority{own: records[1].own, replaced: root(2)}), root(1).with(root(2)...), 1, root(2), true},
		{"a copy from before the last rotation", asked(records[1]), root(2), -1, nil, false},
		{"that copy with the younger CA in it", asked(authority{own: records[1].own, replaced: root(2)}), root(2), -1, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := c.rec.beside(c.told)
			if (got.own != nil) != (c.own >= 0) || got.own != nil && !got.own.Cert.Equal(records[c.own].own.Cert) {
				t.Errorf("the CA is %v, want that of %d rotations", got.own, c.own)
			}
			if !got.replaced.same(c.replaced) {
				t.Errorf("%d CAs count as replaced, want %d", len(got.replaced), len(c.replaced))
			}
			if keeps := got.grace != nil && !got.since.IsZero() && slices.Equal(got.uids, []types.UID{"asked"}); keeps != c.keepsRequests {
				t.Errorf("what was asked of its rotation still counts: %t, want %t", keeps, c.keepsRequests)
			}
		})
	}
}
