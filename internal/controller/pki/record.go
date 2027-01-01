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
	replacedKey      = "replaced.crt"
	rotationUIDKey   = "rotation-uid"
	rotationGraceKey = "rotation-grace-seconds"
	rotationSinceKey = "rotation-since"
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
}

func readRecord(s *corev1.Secret) record {
	return recordOf(readCA(s, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey), s)
}

// recordOf is what s says of own, which it holds.
func recordOf(own *certs.Certificate, s *corev1.Secret) record {
	if own == nil {
		return record{}
	}
	own.Links, _ = certs.ParseCerts(data(s, contract.LinksKey))
	rec := readAsked(s)
	rec.own = own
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
	uids  []types.UID
	grace *int64
	// replace says that what is lost is replaced for one of them.
	replace bool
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
	return record{authority: rotated, uids: w.uids, grace: w.grace}, err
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
	// shown says that Lodia and the components show certificates of the CA.
	shown bool
}

func (rec record) clientStep(told set, w *wish, f clientFacts, issue func(there set) (*certs.Certificate, error)) (record, error) {
	rec = rec.beside(told)
	switch lost := rec.own == nil; {
	case w != nil && lost && w.replace, w != nil && !lost && !f.open && rec.starts(told):
		return rec.begin(*w, told, issue)
	case !lost && f.shown:
		rec.authority = rec.drop()
	}
	return rec, nil
}
