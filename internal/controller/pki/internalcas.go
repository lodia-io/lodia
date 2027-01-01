// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

// internalCA is a CA that nobody trusts but what Lodia runs, so that its rotation waits for no owner
// (docs/decisions/a-new-ca-signs-at-once.md).
type internalCA struct {
	name       string
	credential lodiav1alpha1.RotationCredential
	// bundle has the roots, and pair is the certificate that is shown to those who trust them.
	bundle, pair lodiav1alpha1.Secret
	profile      certs.Profile
	// taken says whether everybody who is shown pair trusts the CA that the bundle has got.
	taken func(*Part, *tenant) bool
	// gone is when nobody shows a certificate of a CA before that of the record any more, and zero while somebody does.
	gone func(*Part, *tenant, record) time.Time
	// told are the CAs that its parties trust, where bundle is not what tells them, and waits says that a pair which is lost stays so for now.
	told  func(*tenant) set
	waits func(*tenant) bool
	// lag is what a rotation still waits for beside the API servers' restart, and empty where that is all.
	lag func(*tenant, record) string
	// cost is what to replace it costs where its key is lost, and over what an object says at the end.
	cost, over string
}

var internalCAs = []internalCA{
	{
		name: etcdCA, credential: lodiav1alpha1.RotationCredentialEtcdCA, bundle: lodiav1alpha1.EtcdCASecret, pair: lodiav1alpha1.APIServerEtcdClientSecret,
		profile: certs.Profile{CommonName: "kube-apiserver-etcd-client", Usages: clientAuth},
		taken:   (*Part).etcdTaken, gone: (*Part).etcdGone, told: (*tenant).etcdTold, waits: (*tenant).etcdPairWaits, lag: (*tenant).etcdLag,
		cost: ", which can interrupt etcd", over: "nothing trusts the old etcd CA",
	},
	{
		name: frontProxyCA, credential: lodiav1alpha1.RotationCredentialFrontProxyCA, bundle: lodiav1alpha1.FrontProxyCASecret, pair: lodiav1alpha1.FrontProxyClientSecret,
		profile: certs.Profile{CommonName: contract.FrontProxyClientCommonName, Usages: clientAuth},
		taken:   (*Part).frontProxyTaken, gone: (*Part).frontProxyGone, lag: (*tenant).frontProxyLag,
		cost: ", which can interrupt extension API servers",
		over: "nothing trusts the old front-proxy CA but an extension API server with a CA file of its own; what any extension API server has open from before lasts until it restarts, see " + frontProxyGuide,
	},
}

// frontProxyTaken goes by the tenant's own copy, from which its extension API servers learn whom to trust.
func (r *Part) frontProxyTaken(t *tenant) bool {
	return t.tenantFollows(t.existing[t.secret(lodiav1alpha1.FrontProxyCASecret)])
}

// frontProxyGone is at once, since the tenant's copy drops a CA only once every API server has restarted, and had time to read the new pair
// (docs/decisions/trust-ends-with-a-restart.md).
func (r *Part) frontProxyGone(t *tenant, rec record) time.Time {
	if leaf := t.ownCertificate(lodiav1alpha1.FrontProxyClientSecret); leaf == nil || !signedBy(leaf, rec.own.Cert) {
		return time.Time{}
	}
	return t.now
}

// internalFacts are what the pass has found beside the record of an internal CA.
type internalFacts struct {
	// open is the queue's.
	open bool
	// first is Seen.NoEtcdYet.
	first bool
	// gone is the CA's.
	gone bool
}

// internalRecord is the record of c as it counts, and lost where an old copy lies in its place.
func (t *tenant) internalRecord(c internalCA) record {
	rec := readRecord(t.existing[t.name("cakey-"+c.name)])
	// Before the first Etcd there is nobody who trusts a CA.
	if t.seen.NoEtcdYet {
		return rec
	}
	return rec.counted(t.internalTold(c), false)
}

func (rec record) internalStep(told set, w *wish, f internalFacts, issue func(there set) (*certs.Certificate, error)) (record, error) {
	if f.first {
		if w == nil {
			return rec, nil
		}
		return rec.alone(*w, told, issue)
	}
	rec = rec.counted(told, false)
	if w != nil && (rec.own != nil || w.replace) && !f.open && rec.starts(told) {
		return rec.begin(*w, told, issue)
	}
	if rec.own != nil && f.gone && told.same(rec.trusted()) {
		rec.authority = rec.drop()
	}
	return rec, nil
}

// restarts says whether what took a bundle with these roots has to start again for that of the record.
// A new CA with a link needs no restart, since who does not know it yet accepts what it signs.
func (rec record) restarts(before set, now time.Time) bool {
	kept := rec.trusted()
	return len(before) == 0 || !kept.only(before.has).same(before) || slices.ContainsFunc(kept, func(c *x509.Certificate) bool {
		return !before.has(c) && (!c.Equal(rec.own.Cert) || !rec.signs(before, false, now))
	})
}

func (t *tenant) internalTold(c internalCA) set {
	if c.told != nil {
		return c.told(t)
	}
	return roots(t.existing[t.secret(c.bundle)])
}

// internalCA takes the record of c a step on, before anything that is derived from it is written.
func (r *Part) internalCA(ctx context.Context, t *tenant, c internalCA) error {
	q := t.internalQueues[c.name]
	rec, asked := t.asks(c.name, c.bundle, &q)
	facts := internalFacts{open: q.open, first: t.seen.NoEtcdYet}
	if rec.own != nil {
		gone := c.gone(r, t, rec)
		facts.gone = come(gone, t.now)
		if len(rec.replaced) > 0 {
			t.wakeAt(gone)
		}
	}
	rec, err := rec.internalStep(t.internalTold(c), asked, facts, r.newCA(t, c.name))
	if err != nil {
		return err
	}
	t.internal[c.name] = rec
	return r.applyRecord(ctx, t, c.name, rec)
}

func (r *Part) internalBundle(ctx context.Context, t *tenant, c internalCA) error {
	name, rec := t.secret(c.bundle), t.internal[c.name]
	stored := t.existing[name]
	pem, err := certs.Bundle(rec.trusted()...)
	if err != nil {
		return err
	}
	r.applyBundle(ctx, t, name, pem, t.restartTime(stored, rec.restarts(roots(stored), t.now)))
	return nil
}

func (r *Part) internalPair(ctx context.Context, t *tenant, c internalCA) error {
	name, rec := t.secret(c.pair), t.internal[c.name]
	stored := t.existing[name]
	leaf, err := certs.Parse(data(stored, lodiav1alpha1.TLSCertKey), data(stored, lodiav1alpha1.TLSPrivateKeyKey))
	switch {
	case err == nil && t.current(leaf, rec.own, c.profile):
		t.wakeAt(certs.RenewalTime(leaf.Cert))
	case err == nil && certs.Matches(leaf.Cert, c.profile) && rec.stays(leaf, t.internalTold(c), c.taken(r, t), t.now):
		t.wakeAt(leaf.Cert.NotAfter)
	case c.waits != nil && c.waits(t):
		t.etcdPairAwaited = true
		return nil
	default:
		if leaf, err = rec.own.Issue(c.profile, t.now, r.LeafLifetime); err != nil {
			return err
		}
		t.wakeAt(certs.RenewalTime(leaf.Cert))
	}
	content, err := tlsContent(leaf, leaf.Links...)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeTLS, content, nil, nil, false)
	return nil
}

func (r *Part) internalStands(t *tenant, c internalCA) standing {
	left, q := t.internalRecord(c), t.internalQueues[c.name]
	return standing{
		left:  left,
		waits: func() rotationStatus { return r.internalWaits(t, c, left) },
		stalled: func(o *lodiav1alpha1.CredentialRotation) (string, string) {
			switch told := t.internalTold(c); {
			case left.own == nil && !t.replaces(o):
				return lostSay(t.name("cakey-"+c.name), c.cost)
			case q.open || !t.seen.NoEtcdYet && len(told) > 0 && !left.starts(told):
				return lodiav1alpha1.ReasonRotationInProgress, q.turn(left, "the "+c.name+" CA")
			case t.writeErr == nil:
				return "", ""
			}
			return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
		},
	}
}

func (r *Part) internalWaits(t *tenant, c internalCA, left record) rotationStatus {
	if message := r.internalLag(t, c, left); message != "" {
		return rotationStatus{ready: waiting(lodiav1alpha1.ReasonCompleting, message)}
	}
	return rotationStatus{
		ready:      metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: c.over},
		completion: &metav1.Time{Time: t.now.UTC()},
	}
}

// internalLag is what the rotation of c still waits for, and empty where it is over.
func (r *Part) internalLag(t *tenant, c internalCA, left record) string {
	if gone := c.gone(r, t, left); len(left.replaced) > 0 && !gone.IsZero() {
		at := "next"
		if !come(gone, t.now) {
			at = "at " + rfc3339(gone)
		}
		return "the old " + c.name + " CA leaves " + t.secret(c.bundle) + " " + at
	}
	if lag := c.lag(t, left); lag != "" {
		return lag
	}
	if !restartedFor(t.components().APIServer, t.existing[t.secret(c.bundle)]) {
		return t.rotationEnd()
	}
	return ""
}

func (t *tenant) frontProxyLag(rec record) string {
	bundle := lodiav1alpha1.FrontProxyCASecret
	switch {
	case len(rec.replaced) > 0:
		return "the old front-proxy CA leaves " + t.secret(bundle) + " once the ConfigMap extension-apiserver-authentication in the tenant has the new one" + t.says()
	case !t.tenantFollows(t.existing[t.secret(bundle)]):
		return t.rotationEnd()
	}
	return ""
}
