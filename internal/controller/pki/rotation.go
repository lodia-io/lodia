// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"bytes"
	"cmp"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statusapply"
)

// clientCANext holds a staged client CA and the kubelet signer that it signed, which no component mounts.
const clientCANext = string(contract.ClientCAKeySecret) + "-next"

// Keys beside tls.crt and tls.key: the kubelet signer of a staged client CA, and what was asked of a rotation (request).
const (
	signerCertKey                  = "signer.crt"
	signerKeyKey                   = "signer.key"
	rotationUIDKey                 = "rotation-uid"
	rotationDistrustTimeKey        = "rotation-distrust-time"
	rotationKubeletCertificatesKey = "rotation-kubelet-certificates"
)

// certifiedFor, with SignerPropagation, is how long the new client CA certifies an old kubelet signer: the longest that a kubelet's certificate lives, and an hour of slack.
const certifiedFor = certs.KubeletClientLifetime + time.Hour

// request is what a Secret records of the object that asked for its rotation
// (docs/decisions/rotations-run-from-secrets.md).
type request struct {
	uid types.UID
	// distrust is when the old credential leaves. A time that does not parse, as after an edit by hand, is zero and has come.
	// The request CA's Secret has none at all after a renewal, which is no rotation.
	distrust time.Time
	revoke   bool
}

func readRequest(s *corev1.Secret) request {
	q := request{uid: types.UID(data(s, rotationUIDKey)), revoke: string(data(s, rotationKubeletCertificatesKey)) == string(lodiav1alpha1.KubeletCertificatesRevoke)}
	q.distrust, _ = time.Parse(time.RFC3339, string(data(s, rotationDistrustTimeKey)))
	return q
}

func (q request) come(now time.Time) bool {
	return q.distrust.IsZero() || !now.Before(q.distrust)
}

func (q request) into(content map[string][]byte) {
	if q.uid == "" {
		return
	}
	content[rotationUIDKey] = []byte(q.uid)
	if !q.distrust.IsZero() {
		content[rotationDistrustTimeKey] = []byte(q.distrust.UTC().Format(time.RFC3339))
	}
	if q.revoke {
		content[rotationKubeletCertificatesKey] = []byte(lodiav1alpha1.KubeletCertificatesRevoke)
	}
}

func (q request) lowered(start time.Time, grace *int64) request {
	if want := start.Add(time.Duration(ptr.Deref(grace, 0)) * time.Second); !q.distrust.IsZero() && want.Before(q.distrust) {
		q.distrust = want
	}
	return q
}

type rotation struct {
	credential lodiav1alpha1.RotationCredential
	objects    []lodiav1alpha1.CredentialRotation
	// staged and stagedSigner are nil unless both can be used.
	// The request on their Secret is next, and the one on the credential's own Secret is held.
	staged, stagedSigner *certs.Certificate
	next, held           request
	// replaced is the client CA that a promotion replaced, until it leaves the bundle.
	replaced []*x509.Certificate
	// open says that a rotation of the request CA is under way, and ends that its time has come, so that the old request CAs leave.
	open, ends bool
	// promotion is when the staged CA takes the client CA's place, once the bundle holds it.
	// With promoting it does so in this pass, or the pass finishes what one before it began.
	promotion time.Time
	promoting bool
	// certified are the old kubelet signers' certificates under the new client CA.
	certified []*x509.Certificate
	// driver is the object that a Secret names, unless it is final, or that takes the rotation over.
	// Without one, starter is the object that may start a rotation, and stage says that the pass starts it.
	driver, starter *lodiav1alpha1.CredentialRotation
	takeOver, stage bool
	// unenforced says, by UID, why the admission policy may not have checked a candidate.
	unenforced map[types.UID]string
}

// request is on the staged Secret until <cp>-cakey-client holds the staged CA.
func (r *rotation) request() request {
	if r.staged != nil && !r.promoting {
		return r.next
	}
	return r.held
}

func (r *rotation) underWay() bool {
	return r.staged != nil || len(r.replaced) > 0 || r.open
}

// final says whether o drives no rotation any more: it is Completed, refused for good, or older than its ControlPlane.
// RecordLost is not final, since the Secret may come back.
// The creation times tell an older one, also where its status is lost, and PKI still writes ControlPlaneNotFound to it.
func final(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return c != nil && (c.Status == metav1.ConditionTrue || c.Reason == lodiav1alpha1.ReasonRotationInProgress || c.Reason == lodiav1alpha1.ReasonPolicyNotEnforced) || predates(o, cp)
}

// predates says whether o asked about an earlier ControlPlane of the name.
func predates(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	return cp != nil && o.CreationTimestamp.Before(&cp.CreationTimestamp)
}

// marked takes a mark of any UID: a copy of a decided object, as a restore makes it, starts nothing either
// (docs/decisions/rotations-run-from-secrets.md).
func marked(o *lodiav1alpha1.CredentialRotation) bool {
	_, ok := o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]
	return ok
}

func rotationsIn(ctx context.Context, reader client.Reader, namespace, name string) ([]lodiav1alpha1.CredentialRotation, error) {
	var list lodiav1alpha1.CredentialRotationList
	if err := reader.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Items, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.Spec.ControlPlaneRef.Name != name
	}), nil
}

func of(objects []lodiav1alpha1.CredentialRotation, credential lodiav1alpha1.RotationCredential) []lodiav1alpha1.CredentialRotation {
	return slices.DeleteFunc(slices.Clone(objects), func(o lodiav1alpha1.CredentialRotation) bool {
		return o.Spec.Credential != credential
	})
}

func (t *tenant) rotations() []*rotation {
	return []*rotation{&t.clientRotation, &t.requestRotation}
}

func (t *tenant) readRotation() {
	rot := &t.clientRotation
	rot.credential = lodiav1alpha1.RotationCredentialClientCA
	next := t.existing[t.name(clientCANext)]
	rot.staged, rot.stagedSigner = t.readStaged(next)
	rot.next = readRequest(next)
	key := t.existing[t.secret(contract.ClientCAKeySecret)]
	rot.held = readRequest(key)
	rot.replaced = readReplaced(key)
	rot.promoting = holdsStaged(key, rot.staged)
	requests := &t.requestRotation
	requests.credential = lodiav1alpha1.RotationCredentialKubeconfigRequestCA
	requests.held, requests.open = t.requestRotationOf(t.existing[t.name("cakey-"+requestCA)])
	t.bundleFound = t.bundleStored()
}

// requestRotationOf reads the request on s, the request CA's Secret, and whether that rotation is under way.
// Beside a CA that cannot be used there is none: such a CA is replaced at once, by no rotation.
func (t *tenant) requestRotationOf(s *corev1.Secret) (request, bool) {
	ca := readRequestCA(s)
	if ca == nil {
		return request{}, false
	}
	q := readRequest(s)
	q.revoke = false
	_, timed := s.Data[rotationDistrustTimeKey]
	return q, timed && (!q.come(t.now) || t.outlived(s, ca.Cert))
}

// outlived says whether a request CA from before ca is still in the bundle or on the record.
func (t *tenant) outlived(s *corev1.Secret, ca *x509.Certificate) bool {
	return predecessorIn(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey), ca) || predecessorIn(data(s, replacedKey), ca)
}

func predecessorIn(pem []byte, ca *x509.Certificate) bool {
	current, _ := requestCAStamp(ca)
	list, _ := certs.ParseCerts(pem)
	return slices.ContainsFunc(list, func(c *x509.Certificate) bool {
		stamp, ok := requestCAStamp(c)
		return ok && stamp < current
	})
}

// requestCA decides which request CA the pass writes at its end, and the request beside it.
func (r *Reconciler) requestCA(t *tenant, s *corev1.Secret, stored *certs.Certificate) error {
	rot := &t.requestRotation
	if stored != nil {
		_, timed := s.Data[rotationDistrustTimeKey]
		// By the time on the Secret as the pass found it.
		// That is written after the bundle, so a new time, by a lowered grace or another driver, is stored first and the next pass acts on it.
		rot.ends = timed && rot.held.come(t.now)
	}
	q := rot.held
	if rot.takeOver {
		q.uid = rot.driver.UID
	}
	if d := rot.driver; d != nil && rot.underWay() {
		q = q.lowered(stored.Cert.NotBefore.Add(certs.Backdate), d.Spec.GracePeriodSeconds)
	}
	rot.stage = rot.starter != nil && !rot.underWay() && t.bundleStored()
	t.requests = stored
	switch {
	case rot.stage:
		ca, err := certs.NewCA(t.stamp(requestCA+"-ca"), t.now, r.LeafLifetime)
		if err != nil {
			return err
		}
		t.requests = ca
		q = request{uid: rot.starter.UID, distrust: ca.Cert.NotBefore.Add(certs.Backdate + time.Duration(ptr.Deref(rot.starter.Spec.GracePeriodSeconds, 0))*time.Second)}
	case stored == nil || !t.now.Before(certs.RenewalTime(stored.Cert)):
		ca, err := certs.NewCA(t.stamp(requestCA+"-ca"), t.now, r.LeafLifetime)
		if err != nil {
			return err
		}
		t.requests = ca
		// Without a time, so that the CA which it replaces stays its day.
		q = request{uid: q.uid}
	case rot.ends && t.outlived(s, stored.Cert):
		// The time then says when they left.
		q.distrust = t.now.UTC().Truncate(time.Second)
	case !rot.ends && !q.distrust.IsZero():
		t.wakeAt(q.distrust)
	}
	rot.held = q
	return nil
}

// holdsStaged says whether the promotion's first write is done, from which on <cp>-cakey-client alone holds the request.
// It goes by the certificate, whatever private key is beside it.
func holdsStaged(key *corev1.Secret, staged *certs.Certificate) bool {
	own, err := certs.ParseCerts(data(key, lodiav1alpha1.TLSCertKey))
	return staged != nil && err == nil && len(own) == 1 && own[0].Equal(staged.Cert)
}

func readReplaced(key *corev1.Secret) []*x509.Certificate {
	replaced, err := certs.ParseCerts(data(key, replacedKey))
	if err != nil || slices.ContainsFunc(replaced, func(c *x509.Certificate) bool { return !c.IsCA }) {
		return nil
	}
	return replaced
}

// replacedBy is the old client CA that a promotion records, its key lost or not, and nothing where that has expired.
func (t *tenant) replacedBy(key *corev1.Secret, staged *x509.Certificate) []*x509.Certificate {
	valid := func(c *x509.Certificate) bool { return !t.now.Before(c.NotBefore) && t.now.Before(c.NotAfter) }
	// Never the staged CA: recorded as its own predecessor, it would push the old one and the signer in use out of the bundle, and every node would be refused.
	if own, err := certs.ParseCerts(data(key, lodiav1alpha1.TLSCertKey)); err == nil && len(own) == 1 && own[0].IsCA && bytes.Equal(own[0].RawIssuer, own[0].RawSubject) && !own[0].Equal(staged) {
		if valid(own[0]) {
			return own
		}
		return nil
	}
	// Where <cp>-cakey-client does not show it the bundle has to, whatever its name: an owner's own client CA is not named as PKI's are.
	trusted, _ := certs.ParseCerts(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey))
	return slices.DeleteFunc(trusted, func(c *x509.Certificate) bool {
		_, isRequestCA := requestCAStamp(c)
		return !c.IsCA || !bytes.Equal(c.RawIssuer, c.RawSubject) || isRequestCA || c.Equal(staged) || !valid(c)
	})
}

// decide finds the object that drives the rotation, or else the oldest that may start one or take it over
// (docs/decisions/rotations-run-from-secrets.md).
func (r *Reconciler) decide(ctx context.Context, t *tenant, rot *rotation, objects []lodiav1alpha1.CredentialRotation) error {
	rot.objects = of(objects, rot.credential)
	candidate := func(o lodiav1alpha1.CredentialRotation) bool { return t.candidate(rot, o) }
	if t.findDriver(rot); rot.driver != nil || !slices.ContainsFunc(rot.objects, candidate) {
		return nil
	}
	// Listed live, since the cache may not show yet that an object is decided.
	live, err := rotationsIn(ctx, r.Reader, t.cp.Namespace, t.cp.Name)
	if err != nil {
		return err
	}
	rot.objects = of(live, rot.credential)
	if t.findDriver(rot); rot.driver != nil {
		return nil
	}
	revoke := rot.request().revoke
	var oldest *lodiav1alpha1.CredentialRotation
	for i := range rot.objects {
		o := &rot.objects[i]
		if !candidate(*o) {
			continue
		}
		why, err := unenforced(ctx, r.Reader, lodiav1alpha1.CredentialRotationPolicy, "the object", o.CreationTimestamp.Time, r.PolicyGrace)
		if err != nil {
			return err
		}
		switch {
		case why != "":
			if rot.unenforced == nil {
				rot.unenforced = map[types.UID]string{}
			}
			rot.unenforced[o.UID] = why
		case rot.underWay() && (o.Spec.KubeletCertificates == lodiav1alpha1.KubeletCertificatesRevoke) != revoke:
		case oldest == nil || older(o, oldest):
			oldest = o
		}
	}
	switch {
	case oldest == nil:
	case rot.underWay():
		rot.driver, rot.takeOver = oldest, true
	default:
		rot.starter = oldest
	}
	return nil
}

func (t *tenant) findDriver(rot *rotation) {
	rot.driver = nil
	q := rot.request()
	for i := range rot.objects {
		if o := &rot.objects[i]; q.uid != "" && o.UID == q.uid && !final(o, t.cp) {
			rot.driver = o
		}
	}
}

func (t *tenant) candidate(rot *rotation, o lodiav1alpha1.CredentialRotation) bool {
	return !final(&o, t.cp) && !marked(&o) && o.UID != rot.next.uid && o.UID != rot.held.uid
}

func older(a, b *lodiav1alpha1.CredentialRotation) bool {
	return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name)) < 0
}

func (t *tenant) readStaged(s *corev1.Secret) (*certs.Certificate, *certs.Certificate) {
	ca := readCA(s)
	if ca == nil || !t.now.Before(ca.Cert.NotAfter) {
		return nil, nil
	}
	signer, err := certs.Parse(data(s, signerCertKey), data(s, signerKeyKey))
	if err != nil || !signer.Cert.IsCA || !signer.Cert.MaxPathLenZero || certs.Verify(signer.Cert, ca.Cert, t.now) != nil {
		return nil, nil
	}
	return ca, signer
}

// clientCA writes <cp>-cakey-client, and returns the client CA that the rest of the pass issues under: c, or the staged one that takes its place
// (docs/decisions/staged-credential-rotation.md).
// A promotion that a pass before left half done is finished first.
func (r *Reconciler) clientCA(ctx context.Context, t *tenant, name string, key *corev1.Secret, c *certs.Certificate) (*certs.Certificate, error) {
	rot := &t.clientRotation
	var content map[string][]byte
	if c != nil && t.now.Before(c.Cert.NotAfter) {
		content = map[string][]byte{lodiav1alpha1.TLSCertKey: key.Data[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: key.Data[lodiav1alpha1.TLSPrivateKeyKey]}
	}
	held := rot.held
	if staged := rot.staged; staged != nil {
		bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
		trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
		if slices.ContainsFunc(trusted, staged.Cert.Equal) && slices.ContainsFunc(trusted, rot.stagedSigner.Cert.Equal) {
			// One second more, since the API server keeps that time to the second.
			rot.promotion = appliedAt(bundle).Add(time.Second + r.SignerPropagation)
		}
		var err error
		switch {
		case rot.promoting:
			if content, err = tlsContent(staged); err != nil {
				return nil, err
			}
			c = staged
		case !rot.promotion.IsZero() && !t.now.Before(rot.promotion):
			if content, err = tlsContent(staged); err != nil {
				return nil, err
			}
			rot.promoting, rot.replaced, c, held = true, t.replacedBy(key, staged.Cert), staged, rot.next
		case !rot.promotion.IsZero():
			t.wakeAt(rot.promotion)
		default:
			t.wakeAt(t.now.Add(r.SignerPropagation))
		}
		// Only now, since what it holds of the old CA has been read.
		if rot.promoting && key != nil && !overwritable(key) && r.remove(ctx, t, key) {
			delete(t.existing, name)
		}
	}
	if rot.takeOver {
		if rot.staged != nil && !rot.promoting {
			rot.next.uid = rot.driver.UID
		} else {
			held.uid = rot.driver.UID
		}
	}
	if d := rot.driver; d != nil && rot.underWay() {
		if rot.staged != nil && !rot.promoting {
			rot.next = rot.next.lowered(rot.staged.Cert.NotBefore.Add(certs.Backdate), d.Spec.GracePeriodSeconds)
		} else if content != nil {
			held = held.lowered(c.Cert.NotBefore.Add(certs.Backdate), d.Spec.GracePeriodSeconds)
		}
	}
	switch {
	// Nothing of the old CA is kept, so no old kubelet signer is either.
	case rot.promoting && len(rot.replaced) == 0:
		held.distrust, held.revoke = t.now.UTC().Truncate(time.Second), true
	case content != nil && rot.staged == nil && len(rot.replaced) > 0 && t.bundleStored() && t.departs(c.Cert, held):
		rot.replaced = nil
		// The time then says when it left.
		held.distrust = t.now.UTC().Truncate(time.Second)
	}
	rot.held = held
	rot.stage = rot.starter != nil && !rot.underWay() && t.bundleStored()
	if content == nil {
		return c, nil
	}
	if len(rot.replaced) > 0 {
		pem, err := certs.Bundle(rot.replaced...)
		if err != nil {
			return nil, err
		}
		content[replacedKey] = pem
	}
	held.into(content)
	r.applyExactly(ctx, t, name, content)
	return c, nil
}

// trustStaged adds the staged client CA and its signer to the bundle as it is stored, where the client CA cannot sign and nothing else writes the bundle
// (docs/decisions/lost-keys-are-put-back.md).
func (r *Reconciler) trustStaged(ctx context.Context, t *tenant) error {
	rot := &t.clientRotation
	stored := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	kept, _ := certs.ParseCerts(data(stored, lodiav1alpha1.CACertKey))
	if rot.staged == nil || len(kept) == 0 {
		return nil
	}
	for _, c := range []*x509.Certificate{rot.staged.Cert, rot.stagedSigner.Cert} {
		if !slices.ContainsFunc(kept, c.Equal) {
			kept = append(kept, c)
		}
	}
	return r.writeClientBundle(ctx, t, stored, kept, nil)
}

// bundleStored is asked before a rotation starts and before the old client CA leaves: the bundle is the one record of what the API servers trust
// (docs/decisions/lost-keys-are-put-back.md).
// The old request CAs leave at their time also where it is lost.
func (t *tenant) bundleStored() bool {
	trusted, _ := certs.ParseCerts(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey))
	return len(trusted) > 0
}

// departs says whether the old client CA may leave: its time has come, and no client of Lodia's is left on a kubeconfig of it (contract.KubeconfigDrain).
func (t *tenant) departs(ca *x509.Certificate, q request) bool {
	if !q.come(t.now) {
		t.wakeAt(q.distrust)
		return false
	}
	end, moved := t.drained(ca)
	if !moved {
		return false
	}
	t.wakeAt(end)
	return !t.now.Before(end)
}

// drained is the time after which no such client is left, and false while a kubeconfig is still of the old CA.
func (t *tenant) drained(ca *x509.Certificate) (time.Time, bool) {
	var end time.Time
	for _, k := range kubeconfigs {
		s := t.existing[t.secret(k.secret)]
		pem := data(s, lodiav1alpha1.TLSCertKey)
		if k.embed {
			pem, _, _ = certs.Embedded(data(s, lodiav1alpha1.KubeconfigKey))
		}
		leaf, err := certs.ParseCerts(pem)
		if err != nil || len(leaf) != 1 || certs.Verify(leaf[0], ca, t.now) != nil {
			return time.Time{}, false
		}
		end = later(end, appliedAt(s).Add(time.Second+contract.KubeconfigDrain))
	}
	return end, true
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// certify gives the old kubelet signers certificates of the new client CA, so that what they signed goes on.
// These are short, since nothing could end them sooner (docs/decisions/staged-credential-rotation.md).
func (r *Reconciler) certify(t *tenant, bundle *corev1.Secret) ([]*x509.Certificate, error) {
	stored := t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]
	var signers []*x509.Certificate
	for _, pem := range [][]byte{data(stored, lodiav1alpha1.TLSCertKey), data(stored, replacedKey), data(bundle, lodiav1alpha1.CACertKey)} {
		list, _ := certs.ParseCerts(pem)
		for _, c := range list {
			if slices.ContainsFunc(t.clientRotation.replaced, func(old *x509.Certificate) bool { return t.signs(old, c) }) && !slices.ContainsFunc(signers, c.Equal) {
				signers = append(signers, c)
			}
		}
	}
	end := t.now.Add(certifiedFor + r.SignerPropagation)
	certified := make([]*x509.Certificate, 0, len(signers))
	for _, c := range signers {
		cert, err := t.cas[clientCA].Certify(c, earlier(end, c.NotAfter))
		if err != nil {
			return nil, err
		}
		certified = append(certified, cert)
	}
	return certified, nil
}

// promote deletes the staged Secrets, a signer of the old CA that still waits among them.
// After a failed write it deletes nothing (remove), and the next pass finishes the promotion.
func (r *Reconciler) promote(ctx context.Context, t *tenant) {
	for _, name := range []string{t.name(clientCANext), t.name(kubeletSignerNext)} {
		if r.remove(ctx, t, t.existing[name]) {
			delete(t.existing, name)
		}
	}
}

// stagedCA writes <cp>-cakey-client-next, for the next pass to trust.
func (r *Reconciler) stagedCA(ctx context.Context, t *tenant) error {
	rot := &t.clientRotation
	name := t.name(clientCANext)
	s := t.existing[name]
	var content map[string][]byte
	switch {
	case rot.promoting:
		return nil
	case rot.staged != nil:
		content = map[string][]byte{}
		for _, k := range []string{lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey, signerCertKey, signerKeyKey} {
			content[k] = s.Data[k]
		}
	case rot.stage:
		ca, err := certs.NewCA(t.stamp(clientCA+"-ca"), t.now, r.CALifetime)
		if err != nil {
			return err
		}
		signer, err := ca.Issue(certs.Profile{CommonName: t.stamp("kubelet-signer"), CA: true}, t.now, r.LeafLifetime)
		if err != nil {
			return err
		}
		if content, err = tlsContent(ca); err != nil {
			return err
		}
		if content[signerCertKey], err = certs.CertPEM(signer.Cert); err != nil {
			return err
		}
		if content[signerKeyKey], err = certs.KeyPEM(signer.Key); err != nil {
			return err
		}
		o := rot.starter
		rot.next = request{uid: o.UID, distrust: ca.Cert.NotBefore.Add(certs.Backdate + time.Duration(ptr.Deref(o.Spec.GracePeriodSeconds, 0))*time.Second), revoke: o.Spec.KubeletCertificates == lodiav1alpha1.KubeletCertificatesRevoke}
		if s != nil && !overwritable(s) && r.remove(ctx, t, s) {
			delete(t.existing, name)
		}
	default:
		r.remove(ctx, t, s)
		return nil
	}
	rot.next.into(content)
	r.applyExactly(ctx, t, name, content)
	return nil
}

// rotated is the rotation read again from the Secrets as the pass leaves them, so that a write that failed does not count.
type rotated struct {
	staged, stagedSigner *certs.Certificate
	replaced             []*x509.Certificate
	request              request
	underWay             bool
}

func (t *tenant) rotated(rot *rotation) rotated {
	var left rotated
	if rot.credential == lodiav1alpha1.RotationCredentialKubeconfigRequestCA {
		left.request, left.underWay = t.requestRotationOf(t.existing[t.name("cakey-"+requestCA)])
		return left
	}
	next := t.existing[t.name(clientCANext)]
	left.staged, left.stagedSigner = t.readStaged(next)
	key := t.existing[t.secret(contract.ClientCAKeySecret)]
	left.request = readRequest(key)
	if left.staged != nil && !holdsStaged(key, left.staged) {
		left.request = readRequest(next)
	}
	left.replaced = readReplaced(key)
	left.underWay = left.staged != nil || len(left.replaced) > 0
	return left
}

// carriers gives the credential's name for a message, and the Secrets that hold its request.
func (t *tenant) carriers(rot *rotation) (string, []string) {
	if rot.credential == lodiav1alpha1.RotationCredentialKubeconfigRequestCA {
		return "the request CA", []string{t.name("cakey-" + requestCA)}
	}
	return "the client CA", []string{t.name(clientCANext), t.secret(contract.ClientCAKeySecret)}
}

func (t *tenant) unattended(rot *rotation) bool {
	left := t.rotated(rot)
	return left.underWay && !slices.ContainsFunc(rot.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.request.uid && !final(&o, t.cp)
	})
}

type rotationStatus struct {
	ready                       metav1.Condition
	start, distrust, completion *metav1.Time
}

func waiting(reason, message string, o *lodiav1alpha1.CredentialRotation) rotationStatus {
	return rotationStatus{
		ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: message},
		start: o.Status.StartTime, distrust: o.Status.DistrustTime, completion: o.Status.CompletionTime,
	}
}

func (r *Reconciler) reportRotations(ctx context.Context, t *tenant) error {
	var errs []error
	for _, rot := range t.rotations() {
		errs = append(errs, r.reportRotation(ctx, t, rot))
	}
	return errors.Join(errs...)
}

func (r *Reconciler) reportRotation(ctx context.Context, t *tenant, rot *rotation) error {
	left := t.rotated(rot)
	what, carriers := t.carriers(rot)
	requests := rot.credential == lodiav1alpha1.RotationCredentialKubeconfigRequestCA
	// By the Secrets as the pass leaves them.
	// An object that was marked before one names it would be lost if that write failed.
	driver := slices.IndexFunc(rot.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.request.uid && !final(&o, t.cp)
	})
	var errs []error
	for i := range rot.objects {
		o := &rot.objects[i]
		ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
		var status rotationStatus
		mark := true
		switch {
		case final(o, nil):
			continue
		case predates(o, t.cp):
			if marked(o) && ready != nil && ready.Reason == lodiav1alpha1.ReasonControlPlaneNotFound {
				continue
			}
			status = waiting(lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+t.cp.Name+" was created at "+t.cp.CreationTimestamp.UTC().Format(time.RFC3339)+", after this object: it is another than the one the object asked about, and nothing is rotated for it", o)
		case i == driver && requests:
			status = t.requestStageOf(o, left)
		case i == driver:
			status = t.stageOf(o, left)
		case rot.unenforced[o.UID] != "":
			status = waiting(lodiav1alpha1.ReasonPolicyNotEnforced, "PKI cannot tell whether the admission policy "+lodiav1alpha1.CredentialRotationPolicy+" checked this object: "+rot.unenforced[o.UID]+"; nothing is rotated for it, create another object once the policy is in place", o)
		// Some Secret names it, so its record is not lost.
		case slices.ContainsFunc(carriers, func(name string) bool { return readRequest(t.existing[name]).uid == o.UID }):
			continue
		case marked(o) && rot.underWay():
			mark = false
			status = waiting(lodiav1alpha1.ReasonRecordLost, "PKI decided this object and no Secret of "+what+" names it: a rotation of "+what+" is under way, which runs to its end from "+strings.Join(carriers, " and ")+", and nothing is rotated for this object", o)
		case marked(o) && string(o.UID) != o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]:
			mark = false
			status = waiting(lodiav1alpha1.ReasonRecordLost, t.copyLost(o, what, carriers), o)
		case marked(o) && requests:
			mark = false
			status = waiting(lodiav1alpha1.ReasonRecordLost, "PKI decided this object and no Secret of the request CA names it: its rotation's Secret, or its own status, is lost; a copy of "+carriers[0]+" naming its UID, put back, carries its rotation on and drops from "+t.secret(lodiav1alpha1.ClientCASecret)+" every request CA issued after the one it holds, with every KubeconfigRequest certificate they signed; without one nothing more is rotated for this object, and a new object is a new rotation", o)
		case marked(o):
			mark = false
			status = waiting(lodiav1alpha1.ReasonRecordLost, "PKI decided this object and no Secret of "+what+" names it: its rotation's Secret, or its own status, is lost; it stands unless "+strings.Join(carriers, " or ")+" naming UID "+string(o.UID)+" comes back, and a new object is a new rotation", o)
		case driver >= 0:
			status = waiting(lodiav1alpha1.ReasonRotationInProgress, "a rotation of "+what+" is under way, which CredentialRotation "+rot.objects[driver].Name+" drives; nothing is rotated for this object", o)
		case o == rot.starter && !rot.stage:
			mark = false
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
		// A take-over whose write failed is made again by the next pass.
		case o == rot.driver && rot.takeOver && requests:
			if t.requests != nil {
				continue
			}
			mark = false
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, "this object takes over the rotation of the request CA under way, which no object drives, once PKI can write it to "+carriers[0]+": "+t.rotationWait(), o)
		case o == rot.driver && rot.takeOver:
			if left.staged != nil || !slices.Contains(t.missingCAs, clientCA) {
				continue
			}
			mark = false
			key := t.secret(contract.ClientCAKeySecret)
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, "this object takes over the rotation of the client CA under way, which no object drives, once PKI can write it to "+key+", whose client CA's key cannot be read: put back the copy of "+key+" taken once it held replaced.crt, when the rotation read Prepared; CertificatesReady says what is missing", o)
		case left.underWay && (o.Spec.KubeletCertificates == lodiav1alpha1.KubeletCertificatesRevoke) != left.request.revoke:
			status = waiting(lodiav1alpha1.ReasonRotationInProgress, "a rotation of "+what+" is under way that asks for other kubelet certificates than this object; nothing is rotated for this object", o)
		default:
			continue
		}
		// First, since an object without the mark would ask again once its status is lost
		// (docs/decisions/rotations-run-from-secrets.md).
		if mark {
			if err := r.mark(ctx, o); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		errs = append(errs, r.applyRotation(ctx, o, status))
	}
	return errors.Join(errs...)
}

// mark leaves o with the resourceVersion of its write, under which the status is written next.
func (r *Reconciler) mark(ctx context.Context, o *lodiav1alpha1.CredentialRotation) error {
	if marked(o) {
		return nil
	}
	read := o.DeepCopy()
	if o.Annotations == nil {
		o.Annotations = map[string]string{}
	}
	o.Annotations[lodiav1alpha1.DecidedUIDAnnotation] = string(o.UID)
	if err := r.Patch(ctx, o, client.MergeFromWithOptions(read, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("mark CredentialRotation %s: %w", o.Name, err)
	}
	return nil
}

func (t *tenant) rotationWait() string {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	if !t.bundleFound {
		return bundle + " was gone or held no certificate when PKI read it: it is the one record of what the API servers trust, and a rotation adds to it and never writes one of its own; PKI writes it again from its records, or CertificatesReady says what to restore"
	}
	return "the client CA cannot sign; CertificatesReady says why"
}

func (t *tenant) stageOf(o *lodiav1alpha1.CredentialRotation, left rotated) rotationStatus {
	bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	if !t.bundleStored() || t.cas[clientCA] == nil && left.staged == nil {
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
	}
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse}}
	at := func(c time.Time) *metav1.Time { return &metav1.Time{Time: c.UTC()} }
	switch {
	case left.staged != nil:
		status.start = at(left.staged.Cert.NotBefore.Add(certs.Backdate))
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
		if slices.ContainsFunc(trusted, left.staged.Cert.Equal) && slices.ContainsFunc(trusted, left.stagedSigner.Cert.Equal) {
			status.ready.Message = fmt.Sprintf("%s trusts the new client CA %s and its kubelet signer; the new CA takes the old one's place once the bundle has held both unchanged long enough for every API server to trust them", t.secret(lodiav1alpha1.ClientCASecret), left.staged.Cert.Subject.CommonName)
			if !t.clientRotation.promotion.IsZero() {
				status.ready.Message = fmt.Sprintf("%s trusts the new client CA %s and its kubelet signer; the new CA takes the old one's place at %s", t.secret(lodiav1alpha1.ClientCASecret), left.staged.Cert.Subject.CommonName, t.clientRotation.promotion.UTC().Format(time.RFC3339))
			}
		} else {
			status.ready.Message = fmt.Sprintf("the new client CA %s and its kubelet signer are staged in %s; %s trusts them next", left.staged.Cert.Subject.CommonName, t.name(clientCANext), t.secret(lodiav1alpha1.ClientCASecret))
		}
		if len(t.replacedBy(t.existing[t.secret(contract.ClientCAKeySecret)], left.staged.Cert)) == 0 {
			status.ready.Message += "; nothing of the old client CA is kept, since it expired or no valid certificate of it is known: " + rejoining("it anchored", "before the promotion")
		}
		if left.request.revoke {
			status.ready.Message += "; " + approvalOff("before the promotion")
		}
	case len(left.replaced) > 0:
		ca := t.cas[clientCA].Cert
		status.start = at(ca.NotBefore.Add(certs.Backdate))
		end, moved := t.drained(ca)
		if !moved {
			status.ready.Reason = lodiav1alpha1.ReasonPreparing
			status.ready.Message = fmt.Sprintf("the new client CA %s is the client CA; Lodia's kubeconfigs move to it", ca.Subject.CommonName)
			if left.request.revoke {
				status.ready.Message += "; " + approvalOff("if it is not")
			}
			break
		}
		distrust := later(left.request.distrust, end)
		status.distrust = at(distrust)
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = fmt.Sprintf("everything Lodia issues is of the new client CA %s; both CAs are trusted until %s", ca.Subject.CommonName, distrust.UTC().Format(time.RFC3339))
		if left.request.revoke {
			status.ready.Message += ", when the old kubelet signers leave with the old CA: " + rejoining("one of them signed", "before then") + "; " + approvalOff("if it is not")
		}
	default:
		status.start = at(t.cas[clientCA].Cert.NotBefore.Add(certs.Backdate))
		if !left.request.distrust.IsZero() {
			status.distrust = at(left.request.distrust)
		}
		pending := t.keepsAnOldRoot(bundle)
		if !pending && t.tenantFollows(bundle) {
			status.completion = at(t.now)
			status.ready = metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "nothing trusts the old client CA; kubelet certificates issued before work until their kubelets renew them, thirty days at most"}
			if left.request.revoke {
				status.ready.Message = "nothing trusts the old client CA or the kubelet signers it signed; if you turned the approval of kubelet certificates off, delete the requests to " + certificatesv1.KubeAPIServerClientKubeletSignerName + " filed while the old CA was trusted before you turn it on again; every node whose certificate one of them signed joins again by " + rejoin + ", and spec.health.holdControllerManager goes back to true once they have"
			}
			break
		}
		gone, with, end := "has left "+t.secret(lodiav1alpha1.ClientCASecret), " with", t.rotationEnd(bundle)
		if pending {
			gone, with, end = "is off the record and leaves "+t.secret(lodiav1alpha1.ClientCASecret)+" at PKI's next write of it", ", with", "the rotation goes on from there"
		}
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old client CA " + gone + "; " + end
		if left.request.revoke {
			status.ready.Message = "the old client CA " + gone + with + " the old kubelet signers: " + rejoining("one of them signed", "if it is not") + "; " + approvalOff("if it is not") + "; " + end
		}
	}
	return status
}

func (t *tenant) requestStageOf(o *lodiav1alpha1.CredentialRotation, left rotated) rotationStatus {
	// PKI then writes no request CA, and adds none to the bundle.
	if !t.bundleStored() || t.cas[clientCA] == nil {
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
	}
	bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	name := t.name("cakey-" + requestCA)
	s := t.existing[name]
	ca := readRequestCA(s).Cert
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse}, start: o.Status.StartTime, distrust: o.Status.DistrustTime}
	_, timed := s.Data[rotationDistrustTimeKey]
	// After a renewal the Secret has no time, and the times in status stay.
	if timed {
		status.start, status.distrust = &metav1.Time{Time: ca.NotBefore.Add(certs.Backdate).UTC()}, nil
		if !left.request.distrust.IsZero() {
			status.distrust = &metav1.Time{Time: left.request.distrust.UTC()}
		}
	}
	trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
	signs := "a new KubeconfigRequest is signed by the new request CA " + ca.Subject.CommonName
	switch {
	case timed && !slices.ContainsFunc(trusted, ca.Equal):
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = "the new request CA " + ca.Subject.CommonName + " is written to " + name + "; " + bundle.Name + " trusts it next, and from then on " + signs
	case timed && !left.request.come(t.now):
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = signs + "; the old request CAs leave " + bundle.Name + " at PKI's first write after " + left.request.distrust.UTC().Format(time.RFC3339) + ", and every KubeconfigRequest certificate signed before the start is refused once the API servers have loaded the bundle without them, about a minute later; a stream such a certificate opened ends with the API server's roll that follows"
	case left.underWay && !predecessorIn(data(bundle, lodiav1alpha1.CACertKey), ca):
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old request CAs have left " + bundle.Name + ": every KubeconfigRequest certificate signed before the start is refused once the API servers have loaded it, about a minute after its write, and a stream such a certificate opened ends with the API server's roll; they leave the record of " + name + " at PKI's next write of it; " + signs
	case left.underWay:
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the time on " + name + " has come: the old request CAs leave " + bundle.Name + " and the record of " + name + " at PKI's next write of them, and every KubeconfigRequest certificate signed before the start is refused once the API servers have loaded the bundle without them, about a minute after that write; a stream such a certificate opened ends with the API server's roll that follows; " + signs
	default:
		if t.tenantFollows(bundle) {
			status.completion = &metav1.Time{Time: t.now.UTC()}
			status.ready = metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "nothing trusts the old request CAs: every KubeconfigRequest certificate signed before the start is refused, and " + signs}
			break
		}
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old request CAs have left " + bundle.Name + ": every KubeconfigRequest certificate signed before the start is refused once the API servers have loaded it, about a minute after its write, and a stream such a certificate opened ends with the API server's roll; " + signs + "; " + t.rotationEnd(bundle)
	}
	return status
}

func (t *tenant) copyLost(o *lodiav1alpha1.CredentialRotation, what string, carriers []string) string {
	uid := o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]
	message := "PKI decided the object this one copies under UID " + uid + ", and this object, made under another UID, drives nothing: "
	if slices.ContainsFunc(carriers, func(name string) bool { return string(readRequest(t.existing[name]).uid) == uid }) {
		message += "that rotation is recorded on " + strings.Join(carriers, " or ") + " and not under way"
	} else {
		message += "no Secret of " + what + " names that UID"
	}
	return message + "; a new object is a new rotation"
}

// keepsAnOldRoot finds a client CA that is off the record, and that a failed write has left in the bundle.
func (t *tenant) keepsAnOldRoot(bundle *corev1.Secret) bool {
	trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
	return slices.ContainsFunc(trusted, func(c *x509.Certificate) bool {
		_, isRequestCA := requestCAStamp(c)
		return bytes.Equal(c.RawIssuer, c.RawSubject) && !isRequestCA && !c.Equal(t.cas[clientCA].Cert)
	})
}

// rejoin is how a refused node comes back.
// Its kubelet shows the old certificate until that expires, and then needs the bootstrap kubeconfig, which kubeadm join has deleted.
// Only one that has not restarted since its join, and whose token is still valid, may get a new one by itself.
const rejoin = "a token from kubeadm token create, then kubeadm reset and kubeadm join on the node"

func rejoining(which, when string) string {
	return "every node whose certificate " + which + " is refused until it joins again, by " + rejoin + "; while those are most of the nodes Health holds the controller manager, which signs the certificates of the nodes that join, so set spec.health.holdControllerManager to false " + when + ", and back to true once they have joined"
}

func approvalOff(when string) string {
	return "if a kubelet signer or a node's certificate leaked, turn the approval of kubelet certificates off " + when + ", the controller manager's or the platform's own, until nothing trusts the old client CA and the requests to " + certificatesv1.KubeAPIServerClientKubeletSignerName + " filed meanwhile are deleted: while the old client CA is trusted beside the new kubelet signer, a node with an old certificate gets one of the new signer; otherwise leave it on, since the nodes that join again need it"
}

// tenantFollows says whether the tenant has lost the trust that the bundle has lost, which Tenant reports
// (docs/decisions/trust-ends-with-a-restart.md).
func (t *tenant) tenantFollows(bundle *corev1.Secret) bool {
	stamp, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation])
	addons := t.cp.Status.Addons
	return err == nil && addons != nil && addons.ClientTrustReductionTime != nil && addons.ClientTrustReductionTime.Time.Equal(stamp)
}

// rotationEnd does not tell the restart of the API servers from Tenant's look, since PKI reads nothing of either.
func (t *tenant) rotationEnd(bundle *corev1.Secret) string {
	return "the rotation ends once every API server has restarted for the bundle's time " + bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] + " and Tenant has found the tenant's " + metav1.NamespaceSystem + "/extension-apiserver-authentication holding the bundle alone; until then status.addons.clientTrustReductionTime of ControlPlane " + t.cp.Name + " is another time, and its AccessReady and Reachable say what the tenant refuses or does not answer"
}

func (r *Reconciler) applyRotation(ctx context.Context, o *lodiav1alpha1.CredentialRotation, status rotationStatus) error {
	c := status.ready
	c.Type, c.ObservedGeneration, c.LastTransitionTime = lodiav1alpha1.ConditionReady, o.Generation, metav1.NewTime(r.Clock.Now())
	all, _, changed, err := statusapply.Merge(o.Status.Conditions, c)
	if err != nil {
		return err
	}
	if !changed && sameTime(o.Status.StartTime, status.start) && sameTime(o.Status.DistrustTime, status.distrust) && sameTime(o.Status.CompletionTime, status.completion) {
		return nil
	}
	fields := map[string]any{}
	for field, at := range map[string]*metav1.Time{"startTime": status.start, "distrustTime": status.distrust, "completionTime": status.completion} {
		if at != nil {
			fields[field] = at.UTC().Format(time.RFC3339)
		}
	}
	if err := (statusapply.Writer{Client: r.Client, Manager: fieldManager, Events: r.Events}).ApplyLocked(ctx, "CredentialRotation", o, o.Status.Conditions, fields, *meta.FindStatusCondition(all, c.Type)); err != nil {
		return fmt.Errorf("apply the status of CredentialRotation %s: %w", o.Name, err)
	}
	return nil
}

func sameTime(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.UTC().Truncate(time.Second).Equal(b.UTC().Truncate(time.Second))
}

// waitRotations is for a pass that returns before it acts on the rotations.
func (r *Reconciler) waitRotations(ctx context.Context, cp *lodiav1alpha1.ControlPlane, objects []lodiav1alpha1.CredentialRotation, reason, message string) error {
	var errs []error
	for i := range objects {
		if o := &objects[i]; !final(o, cp) {
			errs = append(errs, r.applyRotation(ctx, o, waiting(reason, message, o)))
		}
	}
	return errors.Join(errs...)
}

func (r *Reconciler) controlPlaneGone(ctx context.Context, key types.NamespacedName) error {
	objects, err := rotationsIn(ctx, r.Client, key.Namespace, key.Name)
	objects = slices.DeleteFunc(objects, func(o lodiav1alpha1.CredentialRotation) bool {
		ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
		return final(&o, nil) || ready != nil && ready.Reason == lodiav1alpha1.ReasonControlPlaneNotFound
	})
	if err != nil || len(objects) == 0 {
		return err
	}
	// The cache may be behind, and the reason freezes an object's spec until PKI writes another.
	if err := r.Reader.Get(ctx, key, &lodiav1alpha1.ControlPlane{}); !apierrors.IsNotFound(err) {
		return err
	}
	return r.waitRotations(ctx, nil, objects, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+key.Name+" in this namespace")
}

func (t *tenant) rotationNote() string {
	var note strings.Builder
	for _, rot := range t.rotations() {
		if !t.unattended(rot) {
			continue
		}
		what, carriers := t.carriers(rot)
		note.WriteString("; a rotation of " + what + " is under way that no CredentialRotation drives: it runs to its end from " + strings.Join(carriers, " and "))
		if t.rotated(rot).request.revoke {
			note.WriteString(", and the old kubelet signers leave with the old CA: " + rejoining("one of them signed", "before then") + "; " + approvalOff("if it is not"))
		}
	}
	return note.String()
}
