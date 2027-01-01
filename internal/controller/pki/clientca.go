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
	if t.seen.NoEtcdYet {
		return told{}
	}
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

func (r *Part) newCA(t *tenant, ca string) func(there set) (*certs.Certificate, error) {
	return t.newRoot(ca+"-ca", r.CALifetime)
}

func (t *tenant) newRoot(subject string, lifetime time.Duration) func(there set) (*certs.Certificate, error) {
	return func(there set) (*certs.Certificate, error) {
		at := t.after(there)
		return certs.NewCA(stamp(subject, at), at, lifetime)
	}
}

// keep writes what a step has left of a CA, or has it said that the CA is lost.
// gone is when the next step may come, and zero where the run does not know that.
func (r *Part) keep(ctx context.Context, t *tenant, name lodiav1alpha1.RotationCredential, secret lodiav1alpha1.Secret, rec record, gone time.Time, cost string) error {
	if rec.own == nil {
		t.lose(name, secret, cost)
		return nil
	}
	if len(rec.replaced) > 0 {
		t.wakeAt(gone)
	}
	content, err := rec.content()
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, t.secret(secret), corev1.SecretTypeTLS, content, nil, nil, false)
	return nil
}

// clientCA takes the record of the client CA a step on, before anything that is derived from it is written
// (docs/decisions/a-new-ca-signs-at-once.md).
func (r *Part) clientCA(ctx context.Context, t *tenant) error {
	rec, q := t.clientRecord(), t.queues[lodiav1alpha1.RotationCredentialClientCA]
	cost := "costs no more than a rotation of one that is there"
	switch {
	case t.lost[lodiav1alpha1.RotationCredentialKubeletSigner] != "":
		// No API server would be told of a new one.
		q.wish, cost = nil, "waits for Secret "+t.secret(lodiav1alpha1.KubeletSignerSecret)+" or "+t.secret(lodiav1alpha1.ClientCASecret)
	case !t.bundleStored():
		cost = "refuses the controller manager, the scheduler and Lodia for some minutes"
	}
	var shown time.Time
	if rec.own != nil {
		shown = t.clientShown(rec.own.Cert)
	}
	var err error
	if t.client, err = rec.step(t.told().client, q.wish, q.open != "", come(shown, t.now), r.newCA(t, clientCA)); err != nil {
		return err
	}
	return r.keep(ctx, t, lodiav1alpha1.RotationCredentialClientCA, contract.ClientCAKeySecret, t.client, shown, cost)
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
	if len(clients) == 0 || len(signers) == 0 {
		return nil
	}
	requests, ended, err := r.requestCA(ctx, t)
	if err != nil {
		return err
	}
	kept := slices.Concat(clients, signers, requests)
	return r.bundle(ctx, t, lodiav1alpha1.ClientCASecret, kept, t.reduces(kept, past.with(ended...)))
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

func (r *Part) clientWaits(t *tenant) (reason, message string) {
	left, bundle := t.clientRecord(), t.secret(lodiav1alpha1.ClientCASecret)
	switch {
	case len(left.replaced) > 0:
		at := t.says()
		if shown := t.clientShown(left.own.Cert); !shown.IsZero() {
			at = ", at " + rfc3339(shown)
		}
		return lodiav1alpha1.ReasonCompleting, "the old client CA leaves " + bundle + " once Lodia and the control plane's components use the new one" + at
	case !t.told().client.same(left.trusted()):
		return lodiav1alpha1.ReasonCompleting, "the old client CA leaves " + bundle + " next"
	case !t.tenantFollows(t.existing[bundle]):
		return lodiav1alpha1.ReasonCompleting, "the old client CA has left " + bundle + "; " + t.rotationEnd()
	}
	return lodiav1alpha1.ReasonCompleted, "nothing trusts the old client CA"
}
