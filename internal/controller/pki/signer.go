// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

// The keys of what waits to sign: the kubelet signer, and of the ServiceAccount key the second alone.
const (
	nextCertKey = "next.crt"
	nextKeyKey  = "next.key"
)

const signerSubject = "kubelet-signer"

func isSigner(c *x509.Certificate) bool {
	return strings.HasPrefix(c.Subject.CommonName, signerSubject+"@")
}

// signerGrace is what gracePeriodSeconds of a kubelet signer counts as where it is left out: no certificate of a kubelet lives longer.
const signerGrace = int64(certs.KubeletClientLifetime / time.Second)

// signer is <cp>-kubelet-signer: the record of the newest one, and pair, with which the controller manager signs.
// That is one before it, or none, while the newest waits for the API servers.
// A kubelet shows its own certificate alone, so no link helps here (docs/decisions/a-new-ca-signs-at-once.md).
type signer struct {
	record
	pair *certs.Certificate
}

func readSigner(s *corev1.Secret) signer {
	pair, own := readCA(s, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey), readCA(s, nextCertKey, nextKeyKey)
	if own == nil {
		own = pair
	}
	return signer{record: recordOf(own, s), pair: pair}
}

// content has tls.crt and tls.key also where no signer can sign, since the type kubernetes.io/tls wants both keys
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/apis/core/validation/validation.go#L8696-L8702).
func (s signer) content() (map[string][]byte, error) {
	content, err := s.record.content()
	if err != nil || !s.waits() {
		return content, err
	}
	content[nextCertKey], content[nextKeyKey] = content[lodiav1alpha1.TLSCertKey], content[lodiav1alpha1.TLSPrivateKeyKey]
	content[lodiav1alpha1.TLSCertKey], content[lodiav1alpha1.TLSPrivateKeyKey] = []byte{}, []byte{}
	if s.pair != nil {
		pair, err := tlsContent(s.pair)
		if err != nil {
			return nil, err
		}
		maps.Copy(content, pair)
	}
	return content, nil
}

// waits says that the newest one does not sign yet.
func (s signer) waits() bool {
	return s.own != nil && (s.pair == nil || !s.pair.Cert.Equal(s.own.Cert))
}

// cleared drops what was before the newest one where the grace is 0, also while that waits.
// So no API server takes an old certificate any more when the controller manager signs with the new one, and nobody gets a new one for it.
func (s signer) cleared() signer {
	if s.grace != nil && *s.grace == 0 {
		s.replaced = nil
	}
	return s
}

// signerFacts are what the pass has found beside the Secret of the kubelet signer.
type signerFacts struct {
	lentFacts
	// first is Seen.NoEtcdYet: nobody has been told of a signer yet.
	first bool
	// within is how long the controller manager may take to sign with what the Secret holds.
	within time.Duration
}

func (s signer) step(told set, w *wish, f signerFacts, now time.Time, issue func(there set) (*certs.Certificate, error)) (signer, error) {
	f.open = f.open || s.waits()
	rec, err := s.lentStep(told, w, f.lentFacts, now, issue)
	if err != nil {
		return signer{}, err
	}
	rec.own.Links = nil
	next := signer{record: rec, pair: s.pair}.cleared()
	switch {
	case f.first || f.taken && told.same(next.trusted()):
		next.pair = next.own
	case s.pair != nil && (!now.Before(s.pair.Cert.NotAfter) || s.own == nil && !told.has(s.pair.Cert)):
		next.pair = nil
	}
	if next.since.IsZero() && !next.waits() {
		next.since = now.Add(time.Second + f.within).UTC().Truncate(time.Second)
	}
	return next, nil
}

// signerRecord is the signer as it counts, and lost where an old copy lies in its place.
func (t *tenant) signerRecord() signer {
	s := readSigner(t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)])
	s.record = s.beside(t.told().signers)
	return s.cleared()
}

// bare says that a tenant that has run has lost both its kubelet signer and its bundle.
func (t *tenant) bare() bool {
	return !t.seen.NoEtcdYet && !t.bundleStored() && readSigner(t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]).own == nil
}

// restartsFirst says that the API servers have to restart before the newest one signs, since a 0 may have taken one out of the bundle.
// Where nobody signs, the Secret that was lost may have told of a 0.
// Any other waits for no restart, which the bundle may owe to another CA for months.
func (s signer) restartsFirst() bool {
	return len(s.replaced) == 0 || s.pair == nil
}

// restartAwaited says that an API server may still trust a signer that has left the bundle, as on a node that is cut off.
// A rollout that was never whole reports no time, and counts where a 0 is sure.
func (t *tenant) restartAwaited(s signer) bool {
	runs := t.apiServer().RestartTime != nil || len(s.replaced) == 0 && !t.seen.TemplateTime.IsZero()
	return runs && s.restartsFirst() && !t.restartedFor(t.existing[t.secret(lodiav1alpha1.ClientCASecret)])
}

// signerTaken is when every API server trusts s and no signer that has left the bundle, and zero while that hangs on a restart.
func (r *Part) signerTaken(t *tenant, s signer) time.Time {
	if t.restartAwaited(s) {
		return time.Time{}
	}
	return r.taken(t)
}

// kubeletSigner writes the signer before the bundle that trusts it.
func (r *Part) kubeletSigner(ctx context.Context, t *tenant) error {
	q := t.queues[lodiav1alpha1.RotationCredentialKubeletSigner]
	if t.bare() && (q.wish == nil || !q.wish.replace || *q.wish.grace > 0) {
		// The pods still use a signer that no Secret names (docs/decisions/lost-keys-are-put-back.md).
		t.lost[lodiav1alpha1.RotationCredentialKubeletSigner] = "Secrets " + t.secret(lodiav1alpha1.KubeletSignerSecret) + " and " + t.secret(lodiav1alpha1.ClientCASecret) + " are lost or cannot be read: put the newest copy of the first back, or without one the second, or have a CredentialRotation of KubeletSigner with ifLost Replace and gracePeriodSeconds 0, which cuts every node off at once, see " + lostKeys
		return nil
	}
	told, held := t.told().signers, t.signerRecord()
	held.lower(q.lowest)
	taken := r.signerTaken(t, held)
	facts := signerFacts{
		lentFacts: lentFacts{lives: signerGrace, open: q.open != "", taken: come(taken, t.now)},
		first:     t.seen.NoEtcdYet, within: r.SignerPropagation,
	}
	next, err := held.step(told, q.wish, facts, t.now, t.newRoot(signerSubject, r.LeafLifetime))
	if err != nil {
		return err
	}
	t.wakeForLent(next.record)
	if len(next.uids) > 0 {
		t.wakeAt(next.since)
	}
	if next.waits() {
		t.wakeAt(taken)
	}
	content, err := next.content()
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, t.secret(lodiav1alpha1.KubeletSignerSecret), corev1.SecretTypeTLS, content, nil)
	t.signer = next
	return nil
}

func (t *tenant) signerStands() (record, bool) {
	left := t.signerRecord()
	return left.record, left.waits() || len(left.replaced) > 0
}

func (r *Part) signerWaits(t *tenant) (reason, message string) {
	left, bundle := t.signerRecord(), t.secret(lodiav1alpha1.ClientCASecret)
	told, cut := t.told().signers, ""
	if left.cuts() {
		cut = ": " + cutOff + ", see " + joinAgain
	}
	signs := "the controller manager signs with the new kubelet signer from " + rfc3339(left.since) + " on"
	if taken := r.signerTaken(t, left); left.waits() && told.same(left.trusted()) && !taken.IsZero() {
		signs = "the new kubelet signer signs once every API server trusts it, at " + rfc3339(taken)
	} else if left.waits() {
		signs = "the new kubelet signer signs once every API server has restarted and trusts it" + t.says()
	}
	switch {
	case *left.grace == 0 && (left.waits() || t.now.Before(left.since)):
		return lodiav1alpha1.ReasonCompleting, "every node is cut off until it joins again, which works once this object is Completed" + holdFirst + "; " + signs
	case left.waits() || len(left.replaced) > 0 && t.now.Before(left.since):
		if left.cuts() {
			signs += ": a node that joins again before that gets a certificate of the old one"
		}
		return lodiav1alpha1.ReasonPreparing, signs
	case len(left.replaced) > 0 && t.now.Before(left.graceEnd()):
		then := ", and by then every node has renewed its certificate by itself"
		if left.cuts() {
			then = ", and then " + cutOff + holdFirst
		}
		return lodiav1alpha1.ReasonPrepared, "the old kubelet signer is trusted until " + rfc3339(left.graceEnd()) + then + "; a lower gracePeriodSeconds ends it sooner"
	case len(left.replaced) > 0 || !told.same(left.trusted()):
		return lodiav1alpha1.ReasonCompleting, "the old kubelet signer leaves " + bundle + " next" + cut
	case !t.tenantFollows(t.existing[bundle]):
		return lodiav1alpha1.ReasonCompleting, "the old kubelet signer has left " + bundle + cut + "; " + t.rotationEnd()
	}
	return lodiav1alpha1.ReasonCompleted, "nothing trusts the old kubelet signer" + cut
}

// cuts says that the grace ends before the last certificate of an old signer does.
func (s signer) cuts() bool {
	return s.grace != nil && *s.grace < signerGrace
}
