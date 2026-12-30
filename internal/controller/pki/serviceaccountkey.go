// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/pem"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/sakeys"
)

const (
	nextKey = "next.key"
	// signingKeyIDAnnotation tells who reads no data of <cp>-sa-keys which key signs.
	signingKeyIDAnnotation = "lodia.io/signing-key-id"
	// keySetKept is how long a party outside may go on with a key set that it has read, the max-age of internal/discoveryserver.
	keySetKept = time.Hour
	// podTokensRenewed is when each kubelet has renewed the pods' tokens of an hour, the default
	// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/token/token_manager.go#L172-L200).
	podTokensRenewed = time.Hour
)

type keyPair struct {
	sakeys.Key
	private []byte
}

func readKeyPair(private []byte) (*keyPair, error) {
	set, err := sakeys.Load(map[string][]byte{lodiav1alpha1.SigningKeyKey: private})
	if err != nil {
		return nil, err
	}
	return &keyPair{Key: set.SigningKey, private: private}, nil
}

func newKeyPair() (*keyPair, error) {
	key, err := rsa.GenerateKey(rand.Reader, sakeys.Bits)
	if err != nil {
		return nil, err
	}
	private, err := certs.KeyPEM(key)
	if err != nil {
		return nil, err
	}
	return readKeyPair(private)
}

// keyRecord is all that <cp>-sa-keys says: the keys, and what was asked of their rotation
// (docs/decisions/the-serviceaccount-key-in-three-steps.md).
type keyRecord struct {
	record
	// signing is nil where the Secret is lost or cannot be read, and next while no key waits to sign.
	signing, next *keyPair
	// signed are the keys whose tokens are accepted for the grace, without their private halves.
	signed []sakeys.Key
}

func readKeys(s *corev1.Secret) keyRecord {
	if s == nil {
		return keyRecord{}
	}
	set, err := sakeys.Load(s.Data)
	if err != nil {
		return keyRecord{}
	}
	rec := keyRecord{record: readAsked(s), signing: &keyPair{Key: set.SigningKey, private: s.Data[lodiav1alpha1.SigningKeyKey]}}
	if private := s.Data[nextKey]; private != nil {
		if rec.next, err = readKeyPair(private); err != nil {
			return keyRecord{}
		}
	}
	rec.signed = slices.DeleteFunc(set.Keys, func(k sakeys.Key) bool {
		return k.ID == rec.signing.ID || rec.next != nil && k.ID == rec.next.ID
	})
	return rec
}

// published are the keys whose public halves alone stand beside the signing key, so that every API server accepts their tokens.
func (rec keyRecord) published() []sakeys.Key {
	if rec.next == nil {
		return rec.signed
	}
	return append(slices.Clone(rec.signed), rec.next.Key)
}

func (rec keyRecord) content() map[string][]byte {
	content := rec.asked()
	content[lodiav1alpha1.SigningKeyKey] = rec.signing.private
	if rec.next != nil {
		content[nextKey] = rec.next.private
	}
	for _, k := range rec.published() {
		content["verify-"+k.ID+".pub"] = pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: k.PKIX})
	}
	return content
}

func (rec keyRecord) rotating() bool {
	return rec.next != nil || len(rec.signed) > 0
}

// loses says whether after refuses a token that before accepts.
func (rec keyRecord) loses(after keyRecord) bool {
	accepted := append(after.published(), after.signing.Key)
	return rec.signing == nil || slices.ContainsFunc(append(rec.published(), rec.signing.Key), func(k sakeys.Key) bool {
		return !slices.ContainsFunc(accepted, func(a sakeys.Key) bool { return a.ID == k.ID })
	})
}

// keyFacts are what the pass has found beside the record.
type keyFacts struct {
	// open and lowest are the queue's.
	open   bool
	lowest *int64
	// known says that whoever is shown a token of the next key has that key.
	known bool
}

func (rec keyRecord) step(w *wish, f keyFacts, now time.Time, issue func() (*keyPair, error)) (keyRecord, error) {
	lost := rec.signing == nil
	if w != nil && (lost && w.anew || !lost && !rec.rotating() && !f.open) {
		next, err := issue()
		if err != nil {
			return keyRecord{}, err
		}
		rec, f.known = keyRecord{record: record{uids: w.uids, grace: w.grace}, signing: rec.signing, next: next}, false
	}
	grace, at := shorter(rec.grace, f.lowest), now.UTC().Truncate(time.Second)
	switch {
	case rec.next != nil && (lost || *grace == 0):
		return keyRecord{record: record{uids: rec.uids, grace: new(int64(0)), since: at}, signing: rec.next}, nil
	case rec.next != nil && f.known:
		rec.signed = append(slices.Clone(rec.signed), rec.signing.Key)
		rec.signing, rec.next, rec.grace, rec.since = rec.next, nil, grace, at
	case len(rec.signed) > 0:
		if rec.grace = grace; !now.Before(rec.graceEnd()) {
			rec.signed = nil
		}
	}
	return rec, nil
}

// Issuers are those of a tenant whose tokens somebody outside the cluster may check, by the key set that the issuer's discovery document names.
type Issuers struct {
	// Served are those whose documents somebody else serves.
	Served []lodiav1alpha1.ServiceAccountIssuer
	// Public is the one whose documents Lodia publishes, and nil without one.
	// Documents are the ConfigMap with them, as the cache has it, and nil where there is none or it is being deleted.
	Public    *lodiav1alpha1.ServiceAccountIssuer
	Documents *metav1.PartialObjectMetadata
}

func stillSigns(issuer lodiav1alpha1.ServiceAccountIssuer) bool {
	return issuer.StoppedSigningTime == nil
}

func (i Issuers) published() []string {
	if i.Documents == nil {
		return nil
	}
	return strings.Fields(i.Documents.Annotations[discovery.KeyIDsAnnotation])
}

// known is when whoever is shown a token of the next key of s has that key, and zero while the public documents lack it.
func (i Issuers) known(s *corev1.Secret, next string, within time.Duration) time.Time {
	at := settled(s, within)
	if slices.ContainsFunc(i.Served, stillSigns) {
		at = settled(s, within+keySetKept)
	}
	if i.Public != nil && stillSigns(*i.Public) {
		if !slices.Contains(i.published(), next) {
			return time.Time{}
		}
		at = later(at, settled(i.Documents, within+keySetKept))
	}
	return at
}

func (t *tenant) issuers() Issuers {
	t.issuersCount = true
	return t.seen.Issuers
}

// serviceAccountKey takes the record of the ServiceAccount key a step on.
// It makes no other in the place of a lost one without an object that asks for it
// (docs/decisions/lost-keys-are-put-back.md).
func (r *Part) serviceAccountKey(ctx context.Context, t *tenant) error {
	name := t.secret(lodiav1alpha1.ServiceAccountKeysSecret)
	stored := t.existing[name]
	rec := readKeys(stored)
	var next keyRecord
	var err error
	if stored == nil && t.controlledEtcdGeneration() == 0 {
		// An object that waits already gets another one after it.
		next.signing, err = newKeyPair()
	} else {
		facts := keyFacts{open: t.keyQueue.open, lowest: t.keyQueue.lowest}
		if rec.next != nil {
			known := t.issuers().known(stored, rec.next.ID, r.SignerPropagation)
			t.wakeAt(known)
			facts.known = come(known, t.now)
		}
		next, err = rec.step(t.keyQueue.wish, facts, t.now, newKeyPair)
	}
	if err != nil {
		return err
	}
	if next.signing == nil {
		t.unreadable = append(t.unreadable, name)
		return nil
	}
	if len(next.signed) > 0 {
		t.wakeAt(next.graceEnd())
	}
	annotations := t.restartTime(stored, rec.loses(next))
	annotations[signingKeyIDAnnotation] = next.signing.ID
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, next.content(), nil, annotations, false)
	return nil
}

func (r *Part) keyStands(t *tenant) standing {
	name := t.secret(lodiav1alpha1.ServiceAccountKeysSecret)
	left := readKeys(t.existing[name])
	return standing{
		left:  left.record,
		waits: func() rotationStatus { return r.keyWaits(t, left) },
		stalled: func(o *lodiav1alpha1.CredentialRotation) (string, string) {
			// One that has waited for its turn was not made for what was lost since, and goes on waiting.
			waited := says(o, lodiav1alpha1.ReasonRotationInProgress)
			switch {
			case left.signing == nil && waited:
				return lodiav1alpha1.ReasonRotationInProgress, "Secret " + name + " is lost: put its newest copy back, or create another CredentialRotation, which replaces the ServiceAccount key and refuses every token of the old one at once"
			case left.signing != nil && (t.keyQueue.open || left.rotating()):
				return lodiav1alpha1.ReasonRotationInProgress, t.keyQueue.turn(left.record, "the ServiceAccount key")
			case waited || left.signing != nil && t.writeErr == nil:
				return "", ""
			}
			return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
		},
	}
}

func (r *Part) keyWaits(t *tenant, left keyRecord) rotationStatus {
	name, issuers := t.secret(lodiav1alpha1.ServiceAccountKeysSecret), t.issuers()
	stored := t.existing[name]
	var served, serving []string
	for _, issuer := range issuers.Served {
		if served = append(served, issuer.URL); stillSigns(issuer) {
			serving = append(serving, issuer.URL)
		}
	}
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCompleting}}
	if !left.since.IsZero() {
		status.graceEnd = &metav1.Time{Time: left.graceEnd()}
	}
	renewed := left.since.Add(podTokensRenewed)
	restarted := restartedFor(t.components().APIServer, stored)
	switch {
	case left.next != nil:
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		if signs := issuers.known(stored, left.next.ID, r.SignerPropagation); signs.IsZero() {
			status.ready.Message = "the new ServiceAccount key signs about an hour after the public documents hold it; if they take long, APIServerReady of ControlPlane " + t.cp.Name + " says why"
		} else {
			status.ready.Message = "the new ServiceAccount key signs from " + rfc3339(signs) + " on"
		}
		if len(serving) > 0 {
			status.ready.Message += "; add it, key id " + left.next.ID + ", to the documents of " + listed(serving) + " before that"
		}
	case len(left.signed) > 0 && t.now.Before(left.graceEnd()):
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = "the new ServiceAccount key signs, and tokens of the old one are accepted until " + rfc3339(left.graceEnd()) + "; a lower gracePeriodSeconds ends that sooner"
		if renewed.Before(left.graceEnd()) {
			status.ready.Message += ", and from " + rfc3339(renewed) + " on costs no pod that reads its token again, unless that is made for more than an hour"
		}
	case len(left.signed) > 0:
		status.ready.Message = "the old ServiceAccount key leaves Secret " + name + " next"
	case !restarted || issuers.Public != nil && !slices.Equal(issuers.published(), []string{left.signing.ID}):
		status.ready.Message = "the old ServiceAccount key has left Secret " + name
		if contract.RestartTime(stored.Annotations).Before(renewed) {
			status.ready.Message += ", and pods are refused until their kubelets renew their tokens or are restarted"
		}
		if *left.grace == 0 && len(serving) > 0 {
			status.ready.Message += "; add the new one, key id " + left.signing.ID + ", which signs since " + rfc3339(left.since) + ", to the documents of " + listed(serving)
		}
		if restarted {
			status.ready.Message += "; the rotation ends once the public documents hold the new key alone; if that takes long, APIServerReady of ControlPlane " + t.cp.Name + " says why"
		} else {
			status.ready.Message += "; the rotation ends once every API server has restarted; if that takes long, the conditions of ControlPlane " + t.cp.Name + " say why"
		}
	default:
		status.completion = &metav1.Time{Time: t.now.UTC()}
		status.ready.Status, status.ready.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted
		status.ready.Message = "no API server accepts a token of the old ServiceAccount key; a party outside that keeps the issuer's keys does until it reads them again"
		if len(served) > 0 {
			status.ready.Message += "; the old key can leave the documents of " + listed(served)
		}
	}
	return status
}
