// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"bytes"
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

// told is what <cp>-client-ca tells every API server to trust: the client CAs, the kubelet signers and the request CAs.
type told struct{ client, signers, requests set }

func readTold(s *corev1.Secret) told {
	var out told
	bundle, _ := certs.ParseCerts(data(s, lodiav1alpha1.CACertKey))
	for _, c := range bundle {
		switch {
		case isRequestCA(c):
			out.requests = append(out.requests, c)
		case bytes.Equal(c.RawIssuer, c.RawSubject):
			out.client = append(out.client, c)
		default:
			out.signers = append(out.signers, c)
		}
	}
	return out
}

func (t *tenant) told() told {
	return readTold(t.existing[t.secret(lodiav1alpha1.ClientCASecret)])
}

// settled is when everybody who reads s within that time has it as it is now.
// It is one second later, since the API server keeps the time of a write to the second.
func settled(s metav1.Object, within time.Duration) time.Time {
	return appliedAt(s).Add(time.Second + within)
}

func come(at, now time.Time) bool {
	return !at.IsZero() && !now.Before(at)
}

// taken is when every API server has the bundle, and zero while there is none.
func (r *Part) taken(t *tenant) time.Time {
	return takenAt(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], r.SignerPropagation)
}

func takenAt(bundle *corev1.Secret, within time.Duration) time.Time {
	if !isStored(bundle) {
		return time.Time{}
	}
	return settled(bundle, within)
}

// signed is when the controller manager signs with a signer of ca, and zero while none of ca's has taken the place of the one before.
func (t *tenant) signed(ca *x509.Certificate) time.Time {
	s := t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]
	if held := readSigners(s); held.current == nil || !signedBy(held.current.Cert, ca) {
		return time.Time{}
	}
	return settled(s, contract.KubeconfigDrain)
}

// shown is when whoever reads its certificate from one of secrets shows one of ca, and zero while one of them has none of it.
func (t *tenant) shown(ca *x509.Certificate, secrets ...lodiav1alpha1.Secret) time.Time {
	var at time.Time
	for _, secret := range secrets {
		if leaf := t.ownCertificate(secret); leaf == nil || !signedBy(leaf, ca) {
			return time.Time{}
		}
		at = later(at, settled(t.existing[t.secret(secret)], contract.KubeconfigDrain))
	}
	return at
}

// clientShown is when Lodia and the components show certificates of ca alone.
func (t *tenant) clientShown(ca *x509.Certificate) time.Time {
	var secrets []lodiav1alpha1.Secret
	for _, k := range kubeconfigs {
		secrets = append(secrets, k.secret)
	}
	return t.shown(ca, secrets...)
}

// asks reads the record of a CA, and what the objects that wait ask for.
func (t *tenant) asks(ca string, bundle lodiav1alpha1.Secret, q *queue) (record, *wish) {
	rec := readRecord(t.existing[t.name("cakey-"+ca)])
	rec.lower(q.lowest)
	if t.fresh(ca, bundle) {
		// An object that waits already gets another one after it.
		return rec, &wish{replace: true}
	}
	return rec, q.wish
}

func (r *Part) newCA(t *tenant, ca string) func(there set) (*certs.Certificate, error) {
	return func(there set) (*certs.Certificate, error) {
		at := t.after(there)
		return certs.NewCA(stamp(ca+"-ca", at), at, r.CALifetime)
	}
}

func (r *Part) applyRecord(ctx context.Context, t *tenant, ca string, rec record) error {
	if rec.own == nil {
		t.missingCAs = append(t.missingCAs, ca)
		return nil
	}
	content, err := rec.content()
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, t.name("cakey-"+ca), corev1.SecretTypeTLS, content, nil, nil, false)
	return nil
}

// clientCA takes the record of the client CA a step on, before anything that is derived from it is written
// (docs/decisions/a-new-ca-signs-at-once.md).
func (r *Part) clientCA(ctx context.Context, t *tenant) error {
	rec, asked := t.asks(clientCA, lodiav1alpha1.ClientCASecret, &t.clientQueue)
	facts := clientFacts{open: t.clientQueue.open, bare: t.bare()}
	if rec.own != nil {
		signed, shown := t.signed(rec.own.Cert), t.clientShown(rec.own.Cert)
		facts.signed, facts.shown = come(signed, t.now), come(shown, t.now)
		if len(rec.replaced) > 0 {
			t.wakeAt(signed)
			t.wakeAt(shown)
		}
	}
	rec, err := rec.clientStep(t.told().client, asked, facts, t.now, r.newCA(t, clientCA))
	if err != nil {
		return err
	}
	if !rec.since.IsZero() {
		t.wakeAt(rec.graceEnd())
	}
	t.client = rec
	return r.applyRecord(ctx, t, clientCA, rec)
}

// clientRecord is the client CA's record as it counts, and lost where an old copy lies in its place.
func (t *tenant) clientRecord() record {
	return readRecord(t.existing[t.secret(contract.ClientCAKeySecret)]).beside(t.told().client)
}

// after is now, or later where another certificate there would not be older than one made now (youngerThan).
func (t *tenant) after(there set) time.Time {
	at := t.now
	for _, c := range there {
		at = later(at, c.NotBefore.Add(certs.Backdate+time.Second))
	}
	return at
}

// bare says that both the kubelet signer and the bundle are lost.
func (t *tenant) bare() bool {
	return !t.bundleStored() && len(readSigners(t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]).all()) == 0
}

// kubeletSigner writes the signer before the bundle that trusts it.
func (r *Part) kubeletSigner(ctx context.Context, t *tenant) error {
	name := t.secret(lodiav1alpha1.KubeletSignerSecret)
	held := readSigners(t.existing[name])
	bare, ran := t.bare(), !t.seen.NoEtcdYet
	if bare && ran && t.client.needsSigners() {
		// The pods still use a signer that no Secret names (docs/decisions/lost-keys-are-put-back.md).
		t.signerWithoutBundle = true
		return nil
	}
	trusted, taken := t.told().signers, r.taken(t)
	next, err := held.step(t.client, trusted, come(taken, t.now), t.now, func(there set) (*certs.Certificate, error) {
		at := t.after(there)
		return t.client.own.Issue(certs.Profile{CommonName: stamp("kubelet-signer", at), CA: true}, at, r.LeafLifetime)
	})
	if err != nil {
		return err
	}
	if bare && !ran {
		// No component runs before the bundle is there.
		next.current, next.next = next.next, nil
	}
	if next.next != nil && trusted.has(next.next.Cert) {
		t.promotion = taken
		t.wakeAt(taken)
	}
	if next.current != nil {
		t.wakeAt(certs.RenewalTime(next.current.Cert))
	}
	for _, c := range next.replaced {
		t.wakeAt(c.NotAfter)
	}
	content, err := next.content()
	if err != nil {
		return err
	}
	r.applyApart(ctx, t, name, content)
	t.signers, t.signerLost = next, next.current == nil
	return nil
}

// clientBundle writes what every API server is told to trust, from the three records.
// Of a client CA that is lost it keeps what it has.
func (r *Part) clientBundle(ctx context.Context, t *tenant) error {
	kept := t.told().client.with(t.told().signers...)
	if t.client.own != nil {
		kept = t.client.trusted().with(t.signers.all()...)
	}
	if t.signerWithoutBundle || len(kept) == 0 {
		return nil
	}
	requests, past, err := r.requestCA(ctx, t)
	if err != nil {
		return err
	}
	if slices.Contains(t.pending, t.secret(lodiav1alpha1.KubeletSignerSecret)) {
		// The bundle takes a signer only once its key is stored, and loses none before the Secret does.
		return nil
	}
	return r.writeClientBundle(ctx, t, t.existing[t.secret(lodiav1alpha1.ClientCASecret)], kept.with(requests...), past)
}

// clientLeaf is what a kubeconfig shows: a certificate of the client CA once that signs, and until then the stored one.
// Where that has ended, the client CA signs at once, since no other can be had.
// Without the client CA's key the stored one stays, or none, and the file follows the cluster CA alone.
func (r *Part) clientLeaf(t *tenant, stored *certs.Certificate, p certs.Profile) (*certs.Certificate, error) {
	ca, taken := t.client.own, r.taken(t)
	switch {
	case ca == nil:
		return stored, nil
	case stored == nil:
	case t.current(stored, ca, p):
		t.wakeAt(certs.RenewalTime(stored.Cert))
		return stored, nil
	case t.signerWithoutBundle && !signedBy(stored.Cert, ca.Cert) && t.now.Before(stored.Cert.NotAfter):
		// No API server is told of ca before somebody puts the bundle back, and the runbook does that with the stored one.
		return stored, nil
	case t.client.stays(stored, t.told().client, come(taken, t.now), t.now):
		t.wakeAt(taken)
		return stored, nil
	}
	return ca.Issue(p, t.now, r.LeafLifetime)
}

func (r *Part) clientStands(t *tenant) standing {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	left := t.clientRecord()
	return standing{
		left:  left,
		waits: func() rotationStatus { return r.clientWaits(t, left) },
		stalled: func(o *lodiav1alpha1.CredentialRotation) (string, string) {
			switch atOnce := revokes(o) && *graceOf(o) == 0; {
			case t.signerWithoutBundle && (!atOnce || !t.replaces(o)), left.own == nil && !t.replaces(o) && t.bare():
				return lodiav1alpha1.ReasonWaitingForCertificates, "Secret " + bundle + " is gone: put it back, see " + lostKeys + ", or have one CredentialRotation with ifLost Replace, kubeletCertificates Revoke and gracePeriodSeconds 0, which cuts every node off at once"
			case left.own == nil && !t.bundleStored() && !t.seen.NoEtcdYet && revokes(o) && (!atOnce || !t.replaces(o)):
				return lodiav1alpha1.ReasonWaitingForCertificates, "Secret " + bundle + " is gone, and no node keeps its access for a grace without it: put it back, see " + lostKeys + ", or set ifLost to Replace and gracePeriodSeconds to 0, which cuts every node off at once"
			case left.own == nil && !t.replaces(o) && !t.bundleStored():
				return lostSay(t.secret(contract.ClientCAKeySecret), ", which refuses the controller manager, the scheduler and Lodia for some minutes")
			case left.own == nil && !t.replaces(o):
				return lostSay(t.secret(contract.ClientCAKeySecret), ", which costs no more than the rotation itself")
			case t.bundleStored() && (t.clientQueue.open || !left.starts(t.told().client)):
				return lodiav1alpha1.ReasonRotationInProgress, t.clientQueue.turn(left, "the client CA")
			case t.bundleStored() && t.writeErr == nil:
				return "", ""
			}
			return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
		},
	}
}

func (r *Part) clientWaits(t *tenant, left record) rotationStatus {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	graced := left.revoke && *left.grace > 0
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCompleting}}
	if !left.since.IsZero() {
		status.graceEnd = &metav1.Time{Time: left.graceEnd()}
	}
	if !t.bundleStored() {
		message := "Secret " + bundle + " is gone, and the rotation goes on once it is back: " + t.certificatesSay()
		if graced && left.since.IsZero() && t.bare() {
			message += "; with gracePeriodSeconds 0 it goes on without, and every node is cut off at once"
		}
		status.ready = waiting(lodiav1alpha1.ReasonWaitingForCertificates, message)
		return status
	}
	signs := r.handover(t, left.own.Cert)
	at := func(times ...time.Time) string {
		if slices.ContainsFunc(times, time.Time.IsZero) {
			return ""
		}
		return ", at " + rfc3339(slices.MaxFunc(times, time.Time.Compare))
	}
	switch {
	case len(left.replaced) > 0 && graced && left.since.IsZero():
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = "the grace begins once the controller manager signs with the new kubelet signer" + at(signs) + ": a node that joins again before that gets a certificate which ends with the old client CA"
	case len(left.replaced) > 0 && graced && t.now.Before(left.graceEnd()) && !come(signs, t.now):
		// The signer's Secret has been written since, or is lost.
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = "the grace runs until " + rfc3339(left.graceEnd()) + ", and a node that joins again keeps its access once the controller manager is sure to sign with the new kubelet signer" + at(signs)
	case len(left.replaced) > 0 && graced && t.now.Before(left.graceEnd()):
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = "the old client CA is trusted until " + rfc3339(left.graceEnd()) + ", and then " + cutOff + holdFirst + "; a lower gracePeriodSeconds of an object with kubeletCertificates Revoke ends it sooner"
	case len(left.replaced) > 0:
		status.ready.Message = "the old client CA leaves " + bundle + " once the controller manager and Lodia's own clients use the new one" + at(signs, t.clientShown(left.own.Cert))
		if left.revoke {
			status.ready.Message += ", and then " + cutOff + holdFirst
		}
	case !t.told().client.same(left.trusted()):
		status.ready.Message = "the old client CA leaves " + bundle + " next"
	case !t.tenantFollows(t.existing[bundle]):
		status.ready.Message = "the old client CA has left " + bundle
		if left.revoke {
			status.ready.Message += ", and its kubelet signers with it: " + cutOff + ", see " + joinAgain
		}
		status.ready.Message += "; " + t.rotationEnd()
	default:
		status.completion = &metav1.Time{Time: t.now.UTC()}
		status.ready.Status, status.ready.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted
		status.ready.Message = "nothing trusts the old client CA" + t.oldSigners(left)
	}
	return status
}

// handover is when the controller manager signs with a signer of ca, as far as the Secrets tell it.
func (r *Part) handover(t *tenant, ca *x509.Certificate) time.Time {
	next := readSigners(t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]).next
	if next != nil && signedBy(next.Cert, ca) && t.told().signers.has(next.Cert) {
		return r.taken(t).Add(time.Second + contract.KubeconfigDrain)
	}
	return t.signed(ca)
}

func (t *tenant) oldSigners(left record) string {
	if left.revoke {
		return " or its kubelet signers: " + cutOff + ", see " + joinAgain
	}
	var until time.Time
	for _, c := range readSigners(t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]).replaced {
		until = later(until, c.NotAfter)
	}
	if until.IsZero() {
		return ""
	}
	return ", and its kubelet signers are trusted until " + rfc3339(until) + ": if one of them leaked, only a rotation with kubeletCertificates Revoke and gracePeriodSeconds 0 ends them"
}
