// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

// The keys of a CA's Secret beside tls.crt, tls.key and contract.LinksKey.
const (
	replacedKey                    = "replaced.crt"
	rotationUIDKey                 = "rotation-uid"
	rotationGraceKey               = "rotation-grace-seconds"
	rotationSinceKey               = "rotation-since"
	rotationKubeletCertificatesKey = "rotation-kubelet-certificates"
)

// record is all that a CA's Secret says: the CA, and what was asked of its rotation.
type record struct {
	authority
	// uids are the CredentialRotations that asked, and none where Lodia itself did.
	uids []types.UID
	// grace is in seconds and counts from since, which is zero until the owner can act on the rotation.
	// It is nil where nothing waits for one.
	grace *int64
	since time.Time
	// revoke is of the client CA alone: the old kubelet signers leave with their CA.
	revoke bool
}

func readRecord(s *corev1.Secret) record {
	own := readCA(s)
	if own == nil {
		return record{}
	}
	own.Links, _ = certs.ParseCerts(data(s, contract.LinksKey))
	rec := readAsked(s)
	rec.own, rec.revoke = own, string(data(s, rotationKubeletCertificatesKey)) == string(lodiav1alpha1.KubeletCertificatesRevoke)
	rec.replaced, _ = certs.ParseCerts(data(s, replacedKey))
	return rec
}

// readAsked is what s says of who asked for a rotation, and of its grace.
func readAsked(s *corev1.Secret) record {
	var rec record
	for uid := range strings.FieldsSeq(string(data(s, rotationUIDKey))) {
		rec.uids = append(rec.uids, types.UID(uid))
	}
	if seconds := data(s, rotationGraceKey); seconds != nil {
		grace, _ := strconv.ParseInt(string(seconds), 10, 64)
		rec.grace = &grace
	}
	rec.since, _ = time.Parse(time.RFC3339, string(data(s, rotationSinceKey)))
	return rec
}

func (rec record) content() (map[string][]byte, error) {
	leaf, err := tlsContent(rec.own)
	if err != nil {
		return nil, err
	}
	content := rec.asked()
	maps.Copy(content, leaf)
	if links := rec.own.Links; len(links) > 0 {
		if content[contract.LinksKey], err = certs.CertPEM(links[0], links[1:]...); err != nil {
			return nil, err
		}
	}
	if len(rec.replaced) > 0 {
		if content[replacedKey], err = certs.Bundle(rec.replaced...); err != nil {
			return nil, err
		}
	}
	if rec.revoke {
		content[rotationKubeletCertificatesKey] = []byte(lodiav1alpha1.KubeletCertificatesRevoke)
	}
	return content, nil
}

// asked is what readAsked reads.
func (rec record) asked() map[string][]byte {
	content := map[string][]byte{}
	if len(rec.uids) > 0 {
		var uids []string
		for _, uid := range rec.uids {
			uids = append(uids, string(uid))
		}
		content[rotationUIDKey] = []byte(strings.Join(uids, " "))
	}
	if rec.grace != nil {
		content[rotationGraceKey] = strconv.AppendInt(nil, *rec.grace, 10)
	}
	if !rec.since.IsZero() {
		content[rotationSinceKey] = []byte(rec.since.UTC().Format(time.RFC3339))
	}
	return content
}

// wish is what the objects that wait ask of the next rotation, all of them in one.
type wish struct {
	uids   []types.UID
	grace  *int64
	revoke bool
	// replace says that what is lost is replaced for one of them, and replaceAtOnce that one of those is a Revoke of 0.
	replace, replaceAtOnce bool
}

// blind says that nobody knows which nodes the grace would be for, so that the objects with Revoke go on waiting.
func (w *wish) blind(told set) bool {
	return w != nil && w.revoke && *w.grace > 0 && len(told) == 0
}

func (rec record) names(o lodiav1alpha1.CredentialRotation) bool {
	return slices.Contains(rec.uids, o.UID)
}

func (rec record) graceEnd() time.Time {
	return rec.since.Add(time.Duration(*rec.grace) * time.Second)
}

// lower counts while the rotation is under way: after that the grace says when it ended.
func (rec *record) lower(grace *int64) {
	if len(rec.replaced) > 0 && rec.grace != nil && grace != nil && *grace < *rec.grace {
		rec.grace = grace
	}
}

// beside is the record as it counts beside what is told.
// The first write names every CA that is told, so an older one that is told and not named has been dropped, whatever the clock of this operator says.
func (rec record) beside(told set) record {
	return rec.counted(told, !rec.outdated(told))
}

// counted takes gone as against has it.
// It is false where who is told can have come back from before the last write, as etcd's members do with a copy of the management cluster.
func (rec record) counted(told set, gone bool) record {
	if rec.own == nil {
		return record{}
	}
	counted := rec.against(told, gone)
	if counted.own == nil || rec.outdated(told) {
		// A copy from before the rotation under way says nothing of it.
		return record{authority: counted}
	}
	rec.authority = counted
	return rec
}

// outdated says that somebody is told of a CA that came after this record.
func (rec record) outdated(told set) bool {
	return rec.own != nil && told.only(func(c *x509.Certificate) bool { return !rec.replaced.has(c) }).youngerThan(rec.own.Cert)
}

// begin is the first write of a rotation.
func (rec record) begin(w wish, told set, issue func(there set) (*certs.Certificate, error)) (record, error) {
	next, err := issue(rec.trusted().with(told...))
	if err != nil {
		return record{}, err
	}
	rotated, err := rec.rotate(next, told)
	return record{authority: rotated, uids: w.uids, grace: w.grace, revoke: w.revoke}, err
}

// stays says whether a stored certificate of an old CA goes on, since the new one may not sign yet.
// Somebody may trust a single one of those before it, so its links have to lead to each.
func (rec record) stays(stored *certs.Certificate, told set, taken bool, now time.Time) bool {
	refuses := func(root *x509.Certificate) bool {
		return !authority{own: rec.own, replaced: set{root}}.signs(told, taken, now)
	}
	return slices.ContainsFunc(rec.replaced, refuses) && slices.ContainsFunc(rec.replaced, func(root *x509.Certificate) bool {
		return certs.Verify(stored.Cert, root, now, stored.Links...) == nil
	})
}

// alone is the first write before the first Etcd: nobody has been told of a CA yet, so nothing stands before the new one.
func (rec record) alone(w wish, told set, issue func(there set) (*certs.Certificate, error)) (record, error) {
	next, err := issue(rec.trusted().with(told...))
	return record{authority: authority{own: next}, uids: w.uids}, err
}

// clientFacts are what the pass has found beside the record of the client CA.
type clientFacts struct {
	// open is the queue's.
	open bool
	// bare says that both the kubelet signer and the bundle are lost.
	bare bool
	// signed says that the controller manager signs with a signer of the CA, and shown that Lodia and the components show certificates of it.
	signed, shown bool
}

func (rec record) clientStep(told set, w *wish, f clientFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (record, error) {
	behind := len(rec.replaced) > 0 && len(told) > 0 && !told.has(rec.own.Cert)
	rec = rec.beside(told)
	if w != nil && rec.clientStarts(told, *w, f) {
		return rec.begin(*w, told, issue)
	}
	if behind {
		// Whoever joined since then does not know the CA.
		rec.since = time.Time{}
	}
	if rec.revoke && rec.since.IsZero() && f.signed {
		rec.since = now.UTC().Truncate(time.Second)
	}
	if f.signed && f.shown && (!rec.revoke || !now.Before(rec.graceEnd())) {
		rec.authority = rec.drop()
	}
	return rec, nil
}

// requestFacts are what the pass has found beside the record of the request CA.
type requestFacts struct {
	// open is the queue's.
	open bool
	// taken says that every API server has the bundle.
	taken bool
}

// requestStep begins a rotation by itself, too, once the CA is due, and does not wait for an open object where the CA is lost or has ended.
func (rec record) requestStep(told set, w *wish, f requestFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (record, error) {
	rec = rec.beside(told)
	gone := rec.own == nil || !now.Before(rec.own.Cert.NotAfter)
	if w == nil && (gone || !now.Before(certs.RenewalTime(rec.own.Cert))) {
		w = &wish{}
	}
	if w != nil && (gone || !f.open) && rec.starts(told) {
		begun, err := rec.begin(*w, told, issue)
		if err != nil {
			return record{}, err
		}
		// Nothing that an old one signed is valid after that.
		begun.grace, begun.since = shorter(begun.grace, new(absentGrace)), made(begun.own.Cert)
		return begun, nil
	}
	if rec.since.IsZero() {
		rec.grace, rec.since = new(absentGrace), now.UTC().Truncate(time.Second)
	}
	if told.has(rec.own.Cert) && rec.signs(told, f.taken, now) {
		rec.replaced = rec.replaced.only(func(c *x509.Certificate) bool { return now.Before(rec.leaves(c)) })
	}
	return rec, nil
}

// leaves is when a replaced request CA is trusted no longer.
// That is an hour after the last certificate that it can have signed has ended, or before, by the grace.
func (rec record) leaves(c *x509.Certificate) time.Time {
	at := rec.graceEnd()
	for _, o := range rec.trusted() {
		if o.NotBefore.After(c.NotBefore) {
			at = earlier(at, made(o).Add(time.Duration(absentGrace)*time.Second))
		}
	}
	return at
}

// renewed says that no object asked for the rotation, and that whatever the old CAs signed has ended once they leave.
func (rec record) renewed() bool {
	return len(rec.uids) == 0 && rec.grace != nil && *rec.grace == absentGrace
}

func made(c *x509.Certificate) time.Time {
	return c.NotBefore.Add(certs.Backdate)
}

func (rec record) clientStarts(told set, w wish, f clientFacts) bool {
	switch {
	case rec.own == nil:
		return w.replace
	case f.bare:
		return w.replaceAtOnce
	}
	return !f.open && rec.starts(told)
}

// needsSigners says whether the pass stops where both the kubelet signer and the bundle are lost, since then nobody knows what the nodes show.
// Only a Revoke of 0 goes on, until somebody can have joined for it.
func (rec record) needsSigners() bool {
	return !rec.revoke || *rec.grace > 0 || !rec.since.IsZero()
}
