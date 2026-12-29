// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

const requestCASubject = requestCA + "-ca"

// isRequestCA tells a request CA by its subject, since the client CA bundle holds other roots, too.
func isRequestCA(c *x509.Certificate) bool {
	return strings.HasPrefix(c.Subject.CommonName, requestCASubject+"@")
}

// requestCA takes the record of the request CA a step on, and says which request CAs the client CA bundle holds then.
// Those in past may leave it without a restart.
func (r *Part) requestCA(ctx context.Context, t *tenant) (kept, past set, err error) {
	name, told := t.name("cakey-"+requestCA), t.told().requests
	rec := readRecord(t.existing[name])
	rec.lower(t.requestQueue.lowest)
	rec, err = rec.requestStep(told, t.requestQueue.wish, t.requestQueue.named, t.now, func(there set) (*certs.Certificate, error) {
		at := t.after(there)
		return certs.NewCA(stamp(requestCASubject, at), at, r.LeafLifetime)
	})
	if err != nil {
		return nil, nil, err
	}
	t.wakeAt(certs.RenewalTime(rec.own.Cert))
	for _, c := range rec.replaced {
		t.wakeAt(rec.leaves(c))
	}
	content, err := rec.content()
	if err != nil {
		return nil, nil, err
	}
	if r.applyApart(ctx, t, name, content); slices.Contains(t.pending, name) {
		if rec = t.requestRecord(); rec.own == nil {
			return told, nil, nil
		}
	}
	if rec.renewed() {
		past = told
	}
	return rec.trusted(), past, nil
}

// requestRecord is the request CA's record as it counts, and lost where an old copy lies in its place.
func (t *tenant) requestRecord() record {
	return readRecord(t.existing[t.name("cakey-"+requestCA)]).beside(t.told().requests, false)
}

// requestStands says how the request CA stands, and what its rotation waits for.
func (r *Part) requestStands(t *tenant) standing {
	left := t.requestRecord()
	return standing{
		what: "the request CA", left: left,
		waits: func(o *lodiav1alpha1.CredentialRotation) rotationStatus { return r.requestWaits(t, left, o) },
		stalled: func(*lodiav1alpha1.CredentialRotation) (string, string) {
			switch {
			case t.bundleStored() && left.own != nil && !left.starts(t.told().requests):
				return lodiav1alpha1.ReasonRotationInProgress, t.requestQueue.turn(t.cp, left, "the request CA")
			case t.bundleStored() && t.writeErr == nil:
				return "", ""
			}
			return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
		},
	}
}

func (r *Part) requestWaits(t *tenant, left record, o *lodiav1alpha1.CredentialRotation) rotationStatus {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	if !t.bundleStored() {
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, "Secret "+bundle+" is gone, and the rotation goes on once it is back: "+t.certificatesSay(), o)
	}
	trusted, taken := t.told().requests, r.taken(t)
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCompleting}, distrust: &metav1.Time{Time: left.graceEnd()}}
	old := "each kubeconfig issued before " + rfc3339(left.since)
	graced := len(left.replaced) > 0 && *left.grace > 0 && t.now.Before(left.graceEnd())
	switch {
	case graced && !left.signs(trusted, come(taken, t.now), t.now):
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = "the new request CA signs KubeconfigRequests once every API server trusts it, at " + rfc3339(taken)
	case graced:
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = "the new request CA signs every KubeconfigRequest: replace " + old + ", which is refused about a minute after " + rfc3339(left.graceEnd()) + "; a lower gracePeriodSeconds ends it sooner"
	case len(left.replaced) > 0 || !trusted.same(left.trusted()):
		status.ready.Message = "the old request CAs leave " + bundle + " next, and " + old + " is refused about a minute after that"
	case !t.tenantFollows(t.existing[bundle]):
		status.ready.Message = "the old request CAs have left " + bundle + ", and " + old + " is refused about a minute after that; " + t.rotationEnd()
	default:
		status.completion = &metav1.Time{Time: t.now.UTC()}
		status.ready.Status, status.ready.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted
		status.ready.Message = "nothing trusts the old request CAs: " + old + " is refused"
	}
	return status
}
