// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"slices"
	"strconv"
	"strings"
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
	cas, records := rotatedCAs(t, 1)
	now := time.Now()
	oldest, err := certs.NewCA("client-ca@oldest", now.Add(-2*time.Hour), 30*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	linked := record{authority: records[1]}
	behind := linked.counted(set{oldest.Cert}, false)
	for _, c := range []struct {
		name  string
		rec   record
		ca    *certs.Certificate
		told  set
		taken bool
		want  bool
	}{
		{"a link leads to the only one before", linked, cas[0], linked.replaced, false, false},
		{"no link leads to the one that the others trust", behind, oldest, set{oldest.Cert}, false, true},
		{"the others trust all of them", behind, oldest, behind.trusted(), true, false},
	} {
		stored, err := c.ca.Issue(certs.Profile{CommonName: "lodia:operator", Usages: clientAuth}, now, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if got := c.rec.stays(stored, c.told, c.taken, now); got != c.want {
			t.Errorf("%s: the stored certificate stays: %t, want %t", c.name, got, c.want)
		}
	}
}

func TestTheGraceOfARevokeBeginsWithTheNewSigner(t *testing.T) {
	_, records := rotatedCAs(t, 1)
	now := time.Now().UTC().Truncate(time.Second)
	began := now.Add(-time.Minute)
	rec := record{authority: records[1], grace: new(int64(3600)), revoke: true}
	for _, c := range []struct {
		name        string
		told        set
		since, want time.Time
		signed      bool
	}{
		{"the old signer signs", rec.trusted(), time.Time{}, time.Time{}, false},
		{"the new signer signs", rec.trusted(), time.Time{}, now, true},
		{"it has signed for a minute", rec.trusted(), began, began, true},
		{"a bundle from before the rotation is put back", rec.replaced, began, time.Time{}, false},
		{"the bundle is lost", nil, began, began, true},
	} {
		rec.since = c.since
		got, err := rec.clientStep(c.told, nil, clientFacts{signed: c.signed}, now, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !got.since.Equal(c.want) {
			t.Errorf("where %s the grace counts from %s, want %s", c.name, got.since, c.want)
		}
	}
}

func TestAGraceOnlyFallsAndOnlyWhileTheRotationIsUnderWay(t *testing.T) {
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

func TestTheGraceThatObjectsAskForTogether(t *testing.T) {
	const day int64 = 24 * 60 * 60
	cas, records := rotatedCAs(t, 0)
	object := func(uid types.UID, way lodiav1alpha1.KubeletCertificates, grace *int64) lodiav1alpha1.CredentialRotation {
		return lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{UID: uid}, Spec: lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"}, Credential: lodiav1alpha1.RotationCredentialClientCA, KubeletCertificates: way, GracePeriodSeconds: grace}}
	}
	keep := object("keep", lodiav1alpha1.KubeletCertificatesKeep, nil)
	revoke, twoDays := object("revoke", lodiav1alpha1.KubeletCertificatesRevoke, nil), object("two-days", lodiav1alpha1.KubeletCertificatesRevoke, new(2*day))
	for _, c := range []struct {
		name    string
		objects walkedObjects
		open    []types.UID
		next    int64
		lowest  *int64
	}{
		{"a Revoke of two days beside a Keep", walkedObjects{keep, twoDays}, nil, 2 * day, new(2 * day)},
		{"a Revoke that names no grace", walkedObjects{revoke}, nil, 25 * 60 * 60, nil},
		{"a Revoke of two days beside one that names no grace", walkedObjects{revoke, twoDays}, nil, 25 * 60 * 60, new(2 * day)},
		{"a Revoke of two days behind one under way that names no grace", walkedObjects{revoke, twoDays}, []types.UID{"revoke"}, 2 * day, new(int64(25 * 60 * 60))},
	} {
		q, err := (&Part{Reader: c.objects}).readQueue(t.Context(), tenantTold(t, set{cas[0].Cert}), record{authority: records[0], uids: c.open}, lodiav1alpha1.RotationCredentialClientCA, c.objects)
		if err != nil {
			t.Fatal(err)
		}
		if !q.wish.revoke || *q.wish.grace != c.next {
			t.Errorf("%s: Revoke is %t, and the grace %ds, want %ds", c.name, q.wish.revoke, *q.wish.grace, c.next)
		}
		if (q.lowest == nil) != (c.lowest == nil) || c.lowest != nil && *q.lowest != *c.lowest {
			t.Errorf("%s: the rotation under way is shortened by another grace than the named and the open ones", c.name)
		}
	}
}

func TestAnObjectOfTheRecordIsOpenUntilItIsCompletedOrRefused(t *testing.T) {
	now := time.Now()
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
		{"RecordLost, and its record is back", waiting(lodiav1alpha1.ReasonRecordLost, ""), time.Minute, true},
		{"Completed", metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted}, time.Minute, false},
		{"PolicyNotEnforced", waiting(lodiav1alpha1.ReasonPolicyNotEnforced, ""), time.Minute, false},
		{"that it is older than its ControlPlane", waiting(lodiav1alpha1.ReasonControlPlaneNotFound, ""), 2 * time.Hour, false},
	} {
		o := lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{UID: "asked", CreationTimestamp: metav1.NewTime(now.Add(-c.age))}, Spec: lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialClientCA}}
		c.says.Type = lodiav1alpha1.ConditionReady
		o.Status.Conditions = []metav1.Condition{c.says}
		q, err := (&Part{}).readQueue(t.Context(), newTenant(cp, now), record{uids: []types.UID{"asked"}}, lodiav1alpha1.RotationCredentialClientCA, []lodiav1alpha1.CredentialRotation{o})
		if err != nil {
			t.Fatal(err)
		}
		if q.open != c.open {
			t.Errorf("an object that says %s is open: %t, want %t", c.name, q.open, c.open)
		}
	}
}

func TestWhatIsLostStartsARotationOnlyForAnObjectThatSaysReplace(t *testing.T) {
	cas, records := rotatedCAs(t, 1)
	there := record{authority: records[0]}
	bundle := set{cas[0].Cert}
	keep := lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{UID: "keep"}, Spec: lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"}, Credential: lodiav1alpha1.RotationCredentialClientCA}}
	revoke := func(grace int64) lodiav1alpha1.CredentialRotation {
		o := keep
		o.UID, o.Spec.KubeletCertificates, o.Spec.GracePeriodSeconds = types.UID(strconv.FormatInt(grace, 10)), lodiav1alpha1.KubeletCertificatesRevoke, &grace
		return o
	}
	replacing := func(o lodiav1alpha1.CredentialRotation) lodiav1alpha1.CredentialRotation {
		o.Spec.IfLost = lodiav1alpha1.IfLostReplace
		return o
	}
	for _, c := range []struct {
		name    string
		rec     record
		told    set
		facts   clientFacts
		objects walkedObjects
		serves  []types.UID
	}{
		{"nothing is lost", there, bundle, clientFacts{}, walkedObjects{keep}, []types.UID{"keep"}},
		{"nothing is lost, and an object of the rotation before is open", there, bundle, clientFacts{open: true}, walkedObjects{keep, replacing(revoke(0))}, nil},
		{"the CA is lost, a Keep", record{}, bundle, clientFacts{}, walkedObjects{keep}, nil},
		{"the CA is lost, a Keep that says Replace", record{}, bundle, clientFacts{}, walkedObjects{replacing(keep)}, []types.UID{"keep"}},
		{"the CA is lost, a Keep beside a Revoke that says Replace", record{}, bundle, clientFacts{}, walkedObjects{keep, replacing(revoke(3600))}, []types.UID{"keep", "3600"}},
		{"signer and bundle are lost, a Revoke of 0", there, nil, clientFacts{bare: true}, walkedObjects{revoke(0)}, nil},
		{"signer and bundle are lost in the middle of a rotation, a Revoke of 0 that says Replace", there, nil, clientFacts{open: true, bare: true}, walkedObjects{replacing(revoke(0))}, []types.UID{"0"}},
		{"signer and bundle are lost, a Keep that says Replace", there, nil, clientFacts{bare: true}, walkedObjects{replacing(keep)}, nil},
		{"signer and bundle are lost, a Revoke with a grace that says Replace beside a Revoke of 0", there, nil, clientFacts{bare: true}, walkedObjects{replacing(revoke(3600)), revoke(0)}, nil},
		{"signer and bundle are lost, a Revoke of 0 that says Replace beside a Revoke with a grace", there, nil, clientFacts{bare: true}, walkedObjects{revoke(3600), replacing(revoke(0))}, []types.UID{"3600", "0"}},
		{"the bundle is lost, a Revoke with a grace that says Replace", there, nil, clientFacts{}, walkedObjects{replacing(revoke(3600))}, nil},
		{"all are lost, a Revoke with a grace that says Replace", record{}, nil, clientFacts{bare: true}, walkedObjects{replacing(revoke(3600))}, nil},
		{"all are lost, a Keep that says Replace beside a Revoke with a grace", record{}, nil, clientFacts{bare: true}, walkedObjects{revoke(3600), replacing(keep)}, []types.UID{"keep"}},
		{"all are lost, a Keep beside a Revoke with a grace that says Replace", record{}, nil, clientFacts{bare: true}, walkedObjects{replacing(revoke(3600)), keep}, nil},
	} {
		q, err := (&Part{Reader: c.objects}).readQueue(t.Context(), tenantTold(t, c.told), c.rec, lodiav1alpha1.RotationCredentialClientCA, c.objects)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.rec.clientStep(c.told, q.wish, c.facts, time.Now(), func(there set) (*certs.Certificate, error) {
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
	_, records := rotatedCAs(t, 1)
	now := time.Now()
	issue := func(ca authority, name string, from time.Time, lifetime time.Duration) *certs.Certificate {
		t.Helper()
		c, err := ca.own.Issue(certs.Profile{CommonName: name, CA: true}, from, lifetime)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	const day = 24 * time.Hour
	before, ca := records[0], records[1].drop()
	fresh, renewable, ended := issue(ca, "fresh", now.Add(-day), 9*day), issue(ca, "due", now.Add(-7*day), 9*day), issue(ca, "ended", now.Add(-9*day), 8*day)
	old, oldNext := issue(before, "old", now.Add(-2*day), 9*day), issue(before, "next of the old CA", now.Add(-time.Hour), 9*day)
	certified, err := ca.own.Certify(old.Cert, now.Add(day))
	if err != nil {
		t.Fatal(err)
	}
	next := issue(ca, "next", now, 9*day)
	ends := func(s set) (out []string) {
		for _, c := range s {
			out = append(out, c.Subject.CommonName+" until "+rfc3339(c.NotAfter))
		}
		return out
	}
	for _, c := range []struct {
		name          string
		held          signers
		told          set
		current, next *certs.Certificate
		replaced      set
	}{
		{"it is fresh", signers{current: fresh}, set{fresh.Cert}, fresh, nil, nil},
		{"it is due", signers{current: renewable}, set{renewable.Cert}, renewable, next, nil},
		{"it has ended", signers{current: ended}, set{ended.Cert}, nil, next, nil},
		{"one before it has ended", signers{current: fresh, replaced: set{ended.Cert}}, set{fresh.Cert, ended.Cert}, fresh, nil, nil},
		{"one of the old CA waits, and has less than thirty days left", signers{current: renewable, next: oldNext}, set{renewable.Cert, oldNext.Cert}, renewable, next, set{oldNext.Cert}},
		{"one before it is certified already", signers{current: fresh, replaced: set{certified}}, set{old.Cert, certified, fresh.Cert}, fresh, nil, set{certified}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.held.step(record{authority: ca}, c.told, false, now, func(there set) (*certs.Certificate, error) {
				if !there.same(c.held.all().with(c.told...)) {
					t.Errorf("the next signer is made younger than %v, want all that are there", ends(there))
				}
				return next, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if got.current != c.current || got.next != c.next || !slices.Equal(ends(got.replaced), ends(c.replaced)) {
				t.Errorf("the signer is %v, the next one %v, and %v are replaced, want %v", got.current, got.next, ends(got.replaced), ends(c.replaced))
			}
		})
	}
}

func TestACompletedKeepNamesTheLastEndOfTheOldKubeletSigners(t *testing.T) {
	_, records := rotatedCAs(t, 0)
	now := time.Now()
	issue := func(name string, lifetime time.Duration) *certs.Certificate {
		t.Helper()
		c, err := records[0].own.Issue(certs.Profile{CommonName: name, CA: true}, now, lifetime)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first, last := issue("first", time.Hour), issue("last", 2*time.Hour)
	for _, replaced := range []set{{first.Cert, last.Cert}, {last.Cert, first.Cert}} {
		content, err := signers{current: issue("current", 3*time.Hour), replaced: replaced}.content()
		if err != nil {
			t.Fatal(err)
		}
		tn := tenantTold(t, nil)
		tn.existing["dev-kubelet-signer"] = &corev1.Secret{Data: content}
		if message := tn.oldSigners(record{}); !strings.HasPrefix(message, ", and its kubelet signers are trusted until "+rfc3339(last.Cert.NotAfter)+":") {
			t.Errorf("of two old signers it says %q, want the end of the last, %s", message, rfc3339(last.Cert.NotAfter))
		}
	}
}

func TestTheRequestCAWithTime(t *testing.T) {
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
	none, open, taken := requestFacts{}, requestFacts{open: true, taken: true}, requestFacts{taken: true}
	for _, c := range []struct {
		name  string
		rec   record
		told  set
		wish  *wish
		facts requestFacts
		want  record
		links int
	}{
		{"it is at rest", rec(old, nil, 0, now, "asked"), roots(old), nil, none, rec(old, nil, 0, now, "asked"), 0},
		{"it is due", rec(due, nil, 0, now, "asked"), roots(due), nil, none, rec(next, roots(due), longest, now), 1},
		{"it is due, and an object of the rotation before is open", rec(due, nil, 0, now, "asked"), roots(due), nil, open, rec(due, nil, 0, now, "asked"), 0},
		{"it has ended, and an object of the rotation before is open", rec(past, nil, 0, now, "asked"), roots(past), nil, open, rec(next, roots(past), longest, now), 1},
		{"it is due while a rotation is under way", rec(due, roots(current), longest, now), roots(due, current), nil, none, rec(due, roots(current), longest, now), 0},
		{"it is lost", record{}, roots(old, current), nil, none, rec(next, roots(old, current), longest, now), 0},
		{"it is lost while an object waits", record{}, roots(current), asked(hour), none, rec(next, roots(current), hour, now, "next"), 0},
		{"a grace of thirty days", rec(current, nil, 0, now), roots(current), asked(30 * 24 * hour), none, rec(next, roots(current), longest, now, "next"), 1},
		{"an object waits, and one of the rotation before is open", rec(current, nil, 0, now, "asked"), roots(current), asked(hour), open, rec(current, nil, 0, now, "asked"), 0},
		{"the bundle still has one that the last rotation ended", rec(current, nil, 0, now, "asked"), roots(old, current), asked(hour), none, rec(current, nil, 0, now, "asked"), 0},
		{"a rotation under way", rec(current, roots(old), 2*hour, now.Add(-hour), "asked"), roots(old, current), asked(hour), none, rec(current, roots(old), 2*hour, now.Add(-hour), "asked"), 0},
		{"a grace that is over", rec(current, roots(old), hour, now.Add(-hour), "asked"), roots(old, current), nil, open, rec(current, nil, hour, now.Add(-hour), "asked"), 0},
		{"a grace that is over before every API server has the new one, to which no link leads", rec(current, roots(old), 0, now.Add(-hour), "asked"), roots(old, current), nil, requestFacts{open: true}, rec(current, roots(old), 0, now.Add(-hour), "asked"), 0},
		{"a grace of 0 before the bundle has the new one", rec(current, roots(old), 0, now.Add(-hour), "asked"), roots(old), nil, open, rec(current, roots(old), 0, now.Add(-hour), "asked"), 0},
		{"two of them were lost", rec(current, roots(oldest, old), longest, now.Add(-hour)), roots(oldest, old, current), nil, taken, rec(current, roots(oldest, old), longest, now.Add(-hour)), 0},
		{"a copy from before the rotation under way", rec(old, nil, 0, now.Add(-hour), "asked"), roots(old, current), nil, none, rec(old, roots(current), longest, now), 0},
		{"a copy from before the last rotation", rec(old, nil, 0, now.Add(-hour), "asked"), roots(current), nil, none, rec(next, roots(current), longest, now), 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.rec.requestStep(c.told, c.wish, c.facts, now, func(set) (*certs.Certificate, error) { return next, nil })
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
	_, records := rotatedCAs(t, 2)
	root := func(i int) set { return set{records[i].own.Cert} }
	asked := func(a authority) record {
		return record{authority: a, uids: []types.UID{"asked"}, grace: new(int64(3600)), since: time.Now(), revoke: true}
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
			if keeps := got.revoke && got.grace != nil && !got.since.IsZero() && slices.Equal(got.uids, []types.UID{"asked"}); keeps != c.keepsRequests {
				t.Errorf("what was asked of its rotation still counts: %t, want %t", keeps, c.keepsRequests)
			}
		})
	}
}
