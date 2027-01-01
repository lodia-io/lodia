// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"slices"
	"time"

	"go.lodia.io/lodia/internal/certs"
)

// lentFacts are what the pass has found beside the record of a CA that Lodia renews within a year: the kubelet signer or the request CA.
// What it signs ends within lives, in seconds, so the old one leaves by then without anybody's word.
type lentFacts struct {
	lives int64
	// open is the queue's.
	open bool
	// taken says that every API server has the bundle.
	taken bool
}

// lentStep begins a rotation by itself, too, once the CA is due, and does not wait for an open object where the CA is lost or has ended.
// Every CA before it leaves once the grace is over, which counts from since, and the caller sets that to when none of them signs any more.
func (rec record) lentStep(told set, w *wish, f lentFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (record, error) {
	rec = rec.beside(told)
	gone := rec.own == nil || !now.Before(rec.own.Cert.NotAfter)
	if w == nil && (gone || !now.Before(certs.RenewalTime(rec.own.Cert))) {
		w = &wish{}
	}
	if w != nil && (gone || !f.open) && rec.starts(told) {
		begun, err := rec.begin(*w, told, issue)
		begun.grace = shorter(begun.grace, new(f.lives))
		return begun, err
	}
	rec.grace = shorter(rec.grace, new(f.lives))
	if !rec.since.IsZero() && !now.Before(rec.graceEnd()) && told.has(rec.own.Cert) && rec.signs(told, f.taken, now) {
		rec.authority = rec.drop()
	}
	return rec, nil
}

// renewed says that no object asked for the rotation, and that whatever the old CAs signed has ended once they leave.
func (rec record) renewed(lives int64) bool {
	return len(rec.uids) == 0 && rec.grace != nil && *rec.grace == lives
}

func (t *tenant) wakeForLent(rec record) {
	t.wakeAt(certs.RenewalTime(rec.own.Cert))
	t.wakeAt(rec.own.Cert.NotAfter)
	if len(rec.replaced) > 0 {
		t.wakeAt(rec.graceEnd())
	}
}

// lentTrust is what the bundle holds after the write of rec to the Secret name, and what may leave it without a restart.
// It takes a CA only once its key is stored, and loses none before the Secret does.
func (t *tenant) lentTrust(name string, rec, stored record, told set, lives int64) (kept, past set) {
	if slices.Contains(t.pending, name) {
		if rec = stored; rec.own == nil {
			return told, nil
		}
	}
	if rec.renewed(lives) {
		past = told
	}
	return rec.trusted(), past
}

func made(c *x509.Certificate) time.Time {
	return c.NotBefore.Add(certs.Backdate)
}
