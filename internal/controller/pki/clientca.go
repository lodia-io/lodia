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

// told is what <cp>-client-ca tells every API server to trust: the client CAs, the kubelet signers and the request CAs.
type told struct{ client, signers, requests set }

func readTold(s *corev1.Secret) told {
	var out told
	bundle, _ := certs.ParseCerts(data(s, lodiav1alpha1.CACertKey))
	for _, c := range bundle {
		switch {
		case isRequestCA(c):
			out.requests = append(out.requests, c)
		case isSigner(c):
			out.signers = append(out.signers, c)
		default:
			out.client = append(out.client, c)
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
	return t.newRoot(ca+"-ca", r.CALifetime)
}

func (t *tenant) newRoot(subject string, lifetime time.Duration) func(there set) (*certs.Certificate, error) {
	return func(there set) (*certs.Certificate, error) {
		at := t.after(there)
		return certs.NewCA(stamp(subject, at), at, lifetime)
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
	if t.signerWithoutBundle {
		// No API server would be told of a new one.
		asked = nil
	}
	facts := clientFacts{open: t.clientQueue.open}
	if rec.own != nil {
		shown := t.clientShown(rec.own.Cert)
		facts.shown = come(shown, t.now)
		if len(rec.replaced) > 0 {
			t.wakeAt(shown)
		}
	}
	rec, err := rec.clientStep(t.told().client, asked, facts, r.newCA(t, clientCA))
	if err != nil {
		return err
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

// clientBundle writes what every API server is told to trust, from the three records.
// Of a client CA that is lost it keeps what it has.
func (r *Part) clientBundle(ctx context.Context, t *tenant) error {
	signerSecret, clients := t.secret(lodiav1alpha1.KubeletSignerSecret), t.told().client
	if t.client.own != nil {
		clients = t.client.trusted()
	}
	signers, past := t.lentTrust(signerSecret, t.signer.record, t.signerRecord().record, t.told().signers, signerGrace)
	if t.signerWithoutBundle || len(clients) == 0 || len(signers) == 0 {
		return nil
	}
	requests, ended, err := r.requestCA(ctx, t)
	if err != nil {
		return err
	}
	return r.writeClientBundle(ctx, t, t.existing[t.secret(lodiav1alpha1.ClientCASecret)], slices.Concat(clients, signers, requests), past.with(ended...))
}

// clientLeaf is what a kubeconfig shows: a certificate of the client CA once that signs, and until then the stored one.
// Where that has ended, the client CA signs at once, since no other can be had.
func (r *Part) clientLeaf(t *tenant, stored *certs.Certificate, p certs.Profile) (*certs.Certificate, error) {
	ca, taken := t.client.own, r.taken(t)
	switch {
	case stored == nil:
	case t.current(stored, ca, p):
		t.wakeAt(certs.RenewalTime(stored.Cert))
		return stored, nil
	case t.client.stays(stored, t.told().client, come(taken, t.now), t.now):
		t.wakeAt(taken)
		return stored, nil
	}
	return ca.Issue(p, t.now, r.LeafLifetime)
}

func (r *Part) clientStands(t *tenant) standing {
	left := t.clientRecord()
	return standing{
		left:  left,
		waits: func() rotationStatus { return t.clientWaits(left) },
		stalled: func(o *lodiav1alpha1.CredentialRotation) (string, string) {
			switch {
			case t.signerWithoutBundle:
				return lodiav1alpha1.ReasonWaitingForCertificates, t.bareSay()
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

func (t *tenant) clientWaits(left record) rotationStatus {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCompleting}}
	switch {
	case !t.bundleStored():
		status.ready = waiting(lodiav1alpha1.ReasonWaitingForCertificates, "Secret "+bundle+" is gone, and the rotation goes on once it is back: "+t.certificatesSay())
	case len(left.replaced) > 0:
		status.ready.Message = "the old client CA leaves " + bundle + " once Lodia and the control plane's components use the new one"
		if shown := t.clientShown(left.own.Cert); shown.IsZero() {
			status.ready.Message += t.says()
		} else {
			status.ready.Message += ", at " + rfc3339(shown)
		}
	case !t.told().client.same(left.trusted()):
		status.ready.Message = "the old client CA leaves " + bundle + " next"
	case !t.tenantFollows(t.existing[bundle]):
		status.ready.Message = "the old client CA has left " + bundle + "; " + t.rotationEnd()
	default:
		status.completion = &metav1.Time{Time: t.now.UTC()}
		status.ready.Status, status.ready.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted
		status.ready.Message = "nothing trusts the old client CA"
	}
	return status
}
