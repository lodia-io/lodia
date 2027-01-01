// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"strings"
	"time"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const requestCASubject = requestCA + "-ca"

// isRequestCA tells a request CA by its subject, since the client CA bundle holds other roots, too.
func isRequestCA(c *x509.Certificate) bool {
	return strings.HasPrefix(c.Subject.CommonName, requestCASubject+"@")
}

// requestCA takes the record of the request CA a step on, and says which request CAs the client CA bundle holds then.
// Those in past may leave it without a restart.
func (r *Part) requestCA(ctx context.Context, t *tenant) (kept, past set, err error) {
	name, told, taken := t.name("cakey-"+requestCA), t.told().requests, r.taken(t)
	rec, q := t.requestRecord(), t.queues[lodiav1alpha1.RotationCredentialKubeconfigRequestCA]
	rec.lower(q.lowest)
	facts := lentFacts{lives: absentGrace, open: q.open != "", taken: come(taken, t.now)}
	if rec, err = rec.lentStep(told, q.wish, facts, t.now, t.newRoot(requestCASubject, r.LeafLifetime)); err != nil {
		return nil, nil, err
	}
	if rec.since.IsZero() {
		// Lodia alone signs with a request CA, and with the newest from the write that makes it.
		rec.since = later(t.now.UTC().Truncate(time.Second), made(rec.own.Cert))
	}
	t.wakeForLent(rec)
	if !rec.signs(told, come(taken, t.now), t.now) {
		t.wakeAt(taken)
	}
	content, err := rec.content()
	if err != nil {
		return nil, nil, err
	}
	r.applyApart(ctx, t, name, content)
	kept, past = t.lentTrust(name, rec, t.requestRecord(), told, facts.lives)
	return kept, past, nil
}

// requestRecord is the request CA's record as it counts, and lost where an old copy lies in its place.
func (t *tenant) requestRecord() record {
	return readRecord(t.existing[t.name("cakey-"+requestCA)]).beside(t.told().requests)
}

func (r *Part) requestWaits(t *tenant) (reason, message string) {
	left, bundle := t.requestRecord(), t.secret(lodiav1alpha1.ClientCASecret)
	trusted, taken := t.told().requests, r.taken(t)
	old := "each kubeconfig issued before " + rfc3339(left.since)
	graced := len(left.replaced) > 0 && *left.grace > 0 && t.now.Before(left.graceEnd())
	signs, at := left.signs(trusted, come(taken, t.now), t.now), ""
	if trusted.has(left.own.Cert) {
		at = ", at " + rfc3339(taken)
	}
	switch {
	case graced && !signs:
		return lodiav1alpha1.ReasonPreparing, "the new request CA signs KubeconfigRequests once every API server trusts it" + at
	case graced:
		return lodiav1alpha1.ReasonPrepared, "the new request CA signs every KubeconfigRequest: replace " + old + ", which is refused about a minute after " + rfc3339(left.graceEnd()) + "; a lower gracePeriodSeconds ends it sooner"
	case !signs:
		return lodiav1alpha1.ReasonCompleting, "the old request CAs leave " + bundle + " once every API server trusts the new one" + at + ", and " + old + " is refused about a minute after that"
	case len(left.replaced) > 0 || !trusted.same(left.trusted()):
		return lodiav1alpha1.ReasonCompleting, "the old request CAs leave " + bundle + " next, and " + old + " is refused about a minute after that"
	case !t.tenantFollows(t.existing[bundle]):
		return lodiav1alpha1.ReasonCompleting, "the old request CAs have left " + bundle + ", and " + old + " is refused about a minute after that; " + t.rotationEnd()
	}
	return lodiav1alpha1.ReasonCompleted, "nothing trusts the old request CAs: " + old + " is refused"
}
