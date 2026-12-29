// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"time"

	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/certs"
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

// wish is what the objects that wait ask of the next rotation, all of them in one.
type wish struct {
	uids   []types.UID
	grace  *int64
	revoke bool
	// anew says that one of them was made after the CA was lost, as far as Lodia can tell, and anewAtOnce that one of those is a Revoke of 0.
	anew, anewAtOnce bool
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
func (rec record) beside(told set, gone bool) record {
	if rec.own == nil {
		return record{}
	}
	younger := told.youngerThan(rec.own.Cert)
	counted := rec.against(told, gone || len(rec.replaced) == 0 && !younger)
	if counted.own == nil || younger {
		// A copy from before the rotation under way says nothing of it.
		return record{authority: counted}
	}
	rec.authority = counted
	return rec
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

// clientFacts are what the pass has found beside the record of the client CA.
type clientFacts struct {
	// bundle says that the client CA bundle is there, and signer that a kubelet signer or the bundle is.
	bundle, signer bool
	// signed says that the controller manager signs with a signer of the CA, and shown that Lodia and the components show certificates of it.
	signed, shown bool
}

// clientStep is the client CA's record after a pass.
func (rec record) clientStep(told set, w *wish, f clientFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (record, error) {
	behind := len(rec.replaced) > 0 && len(told) > 0 && !told.has(rec.own.Cert)
	rec = rec.beside(told, rec.clientGone(f, now))
	if w != nil && rec.clientStarts(told, *w, f) {
		return rec.begin(*w, told, issue)
	}
	if rec.own == nil {
		return rec, nil
	}
	if behind {
		// Whoever joined since then does not know the CA.
		rec.since = time.Time{}
	}
	if rec.revoke && rec.since.IsZero() && f.signed {
		rec.since = now.UTC().Truncate(time.Second)
	}
	if len(rec.replaced) > 0 && rec.clientGone(f, now) {
		rec.authority = rec.drop()
	}
	return rec, nil
}

func (rec record) clientGone(f clientFacts, now time.Time) bool {
	return f.signed && f.shown && (!rec.revoke || !rec.since.IsZero() && !now.Before(rec.graceEnd()))
}

func (rec record) clientStarts(told set, w wish, f clientFacts) bool {
	switch {
	case w.revoke && *w.grace > 0 && !f.bundle:
		// Nobody knows which nodes the grace would be for.
		return false
	case rec.own == nil && !w.anew:
		return false
	case rec.own != nil && !f.signer:
		return w.anewAtOnce
	}
	return rec.starts(told)
}

// needsSigners says whether the pass stops where both the kubelet signer and the bundle are lost, since then nobody knows what the nodes show.
// Only a Revoke of 0 goes on, until somebody can have joined for it.
func (rec record) needsSigners() bool {
	return !rec.revoke || *rec.grace > 0 || !rec.since.IsZero()
}
