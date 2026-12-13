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

// clientCANext is <cp>-cakey-client-next: the client CA a CredentialRotation
// staged, with the kubelet signer it signed, which no component mounts.
const clientCANext = "cakey-client-next"

// The keys of <cp>-cakey-client-next beside the staged CA's tls.crt and
// tls.key, and those of the request it carries, which <cp>-cakey-client takes
// at the promotion and keeps until another CA takes its place.
const (
	signerCertKey                  = "signer.crt"
	signerKeyKey                   = "signer.key"
	rotationUIDKey                 = "rotation-uid"
	rotationDistrustTimeKey        = "rotation-distrust-time"
	rotationKubeletCertificatesKey = "rotation-kubelet-certificates"
)

// certifiedFor, with SignerPropagation, is how long after its promotion the
// new client CA certifies an old kubelet signer: the longest a kubelet
// certificate lives, and an hour of slack.
const certifiedFor = certs.KubeletClientLifetime + time.Hour

// request is what a rotation's Secret records of the object that asked: its
// UID, when the old credential leaves the bundle, and, for the client CA,
// Revoke.
type request struct {
	uid types.UID
	// distrust is zero where the Secret holds no time that parses. For the
	// client CA only a hand edit leaves that, and it counts as a time that has
	// come; for the request CA an absent time, which a renewal leaves, is no
	// rotation's, and only one present that does not parse has come.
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

// lowered is q with its time no later than start plus grace: the time on the
// Secret only falls, and one that does not parse stays as it is.
func (q request) lowered(start time.Time, grace *int64) request {
	if want := start.Add(time.Duration(ptr.Deref(grace, 0)) * time.Second); !q.distrust.IsZero() && want.Before(q.distrust) {
		q.distrust = want
	}
	return q
}

// rotation is the rotation of one credential of a ControlPlane: what the pass
// found and what it does.
type rotation struct {
	// credential is the credential it replaces, and objects the ControlPlane's
	// CredentialRotations of that credential.
	credential lodiav1alpha1.RotationCredential
	objects    []lodiav1alpha1.CredentialRotation
	// staged and stagedSigner are the CA and the kubelet signer
	// <cp>-cakey-client-next holds, nil unless both can be used, and next the
	// request it carries; held is the request the credential's own Secret
	// carries, <cp>-cakey-client or <cp>-cakey-kubeconfig-requests, and for
	// the request CA, from the pass that writes it, the request it writes.
	staged, stagedSigner *certs.Certificate
	next, held           request
	// replaced is what <cp>-cakey-client records under replacedKey of the
	// client CA a promotion replaced, until it leaves the bundle.
	replaced []*x509.Certificate
	// open says a rotation of the request CA is under way, and ends that the
	// time on its Secret, as the pass read it, has come, so that the pass
	// keeps no request CA issued before the one the Secret holds.
	open, ends bool
	// promotion is when the staged CA takes the client CA's place once the
	// bundle holds it; promoting says the pass promotes it, or finishes a
	// promotion a restart or a failed write left, which the pass reads from
	// <cp>-cakey-client holding the staged CA's certificate.
	promotion time.Time
	promoting bool
	// certified are the old kubelet signers the new client CA certified in the
	// pass that promotes it.
	certified []*x509.Certificate
	// driver is the object a Secret names, with no final condition, or the
	// one that takes the rotation over; starter is the object whose rotation
	// the pass would stage, and stage says it does.
	driver, starter *lodiav1alpha1.CredentialRotation
	takeOver, stage bool
	// unenforced says, by UID, why the admission policy may not have checked a
	// candidate.
	unenforced map[types.UID]string
}

// request is the rotation's request: the staged Secret's while it holds a
// staged CA that <cp>-cakey-client does not hold yet, <cp>-cakey-client's
// otherwise.
func (r *rotation) request() request {
	if r.staged != nil && !r.promoting {
		return r.next
	}
	return r.held
}

// underWay says whether a rotation is under way: from its staging until the
// old client CA, or the old request CAs, have left the bundle.
func (r *rotation) underWay() bool {
	return r.staged != nil || len(r.replaced) > 0 || r.open
}

// final says whether o's Ready is one PKI writes nothing over: Completed or
// a refusal, and ControlPlaneNotFound on an object created before cp, which
// both creation times decide, so that it needs no status; cp is nil where no
// ControlPlane of the name exists.
func final(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return c != nil && (c.Status == metav1.ConditionTrue || c.Reason == lodiav1alpha1.ReasonRotationInProgress || c.Reason == lodiav1alpha1.ReasonPolicyNotEnforced) || predates(o, cp)
}

// predates says whether o was created before cp: the ControlPlane it asked
// about is gone, and one made again under the name is another.
func predates(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	return cp != nil && o.CreationTimestamp.Before(&cp.CreationTimestamp)
}

// marked says whether PKI, or anyone, has marked o as decided: a marked object
// is never a candidate, whatever UID the mark holds.
func marked(o *lodiav1alpha1.CredentialRotation) bool {
	_, ok := o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]
	return ok
}

// rotationsIn lists the CredentialRotations that name the ControlPlane, of
// every credential, through reader: the manager's cache, which holds the kind
// whole, or the API server.
func rotationsIn(ctx context.Context, reader client.Reader, namespace, name string) ([]lodiav1alpha1.CredentialRotation, error) {
	var list lodiav1alpha1.CredentialRotationList
	if err := reader.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Items, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.Spec.ControlPlaneRef.Name != name
	}), nil
}

// of keeps the objects of credential: a rotation of one credential never
// drives, starts, takes over or refuses an object of another.
func of(objects []lodiav1alpha1.CredentialRotation, credential lodiav1alpha1.RotationCredential) []lodiav1alpha1.CredentialRotation {
	return slices.DeleteFunc(slices.Clone(objects), func(o lodiav1alpha1.CredentialRotation) bool {
		return o.Spec.Credential != credential
	})
}

// rotations are the ControlPlane's rotations, one per credential.
func (t *tenant) rotations() []*rotation {
	return []*rotation{&t.clientRotation, &t.requestRotation}
}

// readRotation reads the client CA's rotation from <cp>-cakey-client-next and
// <cp>-cakey-client, and the request CA's from
// <cp>-cakey-kubeconfig-requests, as the pass found them.
func (t *tenant) readRotation() {
	rot := &t.clientRotation
	rot.credential = lodiav1alpha1.RotationCredentialClientCA
	next := t.existing[t.name(clientCANext)]
	rot.staged, rot.stagedSigner = t.readStaged(next)
	rot.next = readRequest(next)
	key := t.existing[t.name("cakey-"+clientCA)]
	rot.held = readRequest(key)
	rot.replaced = readReplaced(key)
	rot.promoting = holdsStaged(key, rot.staged)
	requests := &t.requestRotation
	requests.credential = lodiav1alpha1.RotationCredentialKubeconfigRequestCA
	requests.held, requests.open = t.requestRotationOf(t.existing[t.name("cakey-"+requestCA)])
	t.bundleFound = t.bundleStored()
}

// requestRotationOf reads what s, <cp>-cakey-kubeconfig-requests, holds of a
// rotation of the request CA: the request, beside a request CA PKI can use
// alone, since a lost or unreadable one is replaced at once by a CA no
// rotation made; and whether the rotation is under way: the time on s has not
// come, or the stored bundle or s's record still holds a request CA issued
// before the one s holds. A time that does not parse has come, and an absent
// one is no rotation's.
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

// outlived says whether the stored bundle or s's record holds a request CA
// issued before ca, by the stamp in its subject.
func (t *tenant) outlived(s *corev1.Secret, ca *x509.Certificate) bool {
	return predecessorIn(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey), ca) || predecessorIn(data(s, replacedKey), ca)
}

// predecessorIn says whether pem holds a request CA issued before ca, by the
// stamp in its subject.
func predecessorIn(pem []byte, ca *x509.Certificate) bool {
	current, _ := requestCAStamp(ca)
	list, _ := certs.ParseCerts(pem)
	return slices.ContainsFunc(list, func(c *x509.Certificate) bool {
		stamp, ok := requestCAStamp(c)
		return ok && stamp < current
	})
}

// requestCA decides the request CA the pass writes at its end, t.requests,
// and the request it carries: a new CA for the rotation an object starts,
// with no rotation of it under way, the client CA able to sign and
// <cp>-client-ca stored with a certificate in it, its time the start plus the
// object's grace, the start being the new CA's NotBefore plus the backdate;
// otherwise a new CA in place of stored where it is lost, unreadable or due
// for its renewal, which carries no time, so that the CA it replaces stays its
// day, and no request where stored is lost or unreadable; otherwise stored.
// The driver's grace and a take-over write onto stored's request while a
// rotation is under way, its time only falling. The end comes from the time
// on s as the pass read it: s is written at the end of the pass, after the
// bundle, so a time a take-over or a lowered grace brings is recorded first,
// and the next pass, which that write starts, ends the rotation; where the
// write is refused the time recorded before stands. Once that time has come
// the pass keeps no request CA issued before stored, and the write that drops
// the last of them sets the time to the pass's, the time they left.
func (r *Reconciler) requestCA(t *tenant, s *corev1.Secret, stored *certs.Certificate) error {
	rot := &t.requestRotation
	if stored != nil {
		_, timed := s.Data[rotationDistrustTimeKey]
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
		q = request{uid: q.uid}
	case rot.ends && t.outlived(s, stored.Cert):
		q.distrust = t.now.UTC().Truncate(time.Second)
	case !rot.ends && !q.distrust.IsZero():
		t.wakeAt(q.distrust)
	}
	rot.held = q
	return nil
}

// holdsStaged says whether key's certificate is the staged CA, whatever the
// key beside it: the promotion's first write is done, and from it key alone
// holds the request.
func holdsStaged(key *corev1.Secret, staged *certs.Certificate) bool {
	own, err := certs.ParseCerts(data(key, lodiav1alpha1.TLSCertKey))
	return staged != nil && err == nil && len(own) == 1 && own[0].Equal(staged.Cert)
}

// readReplaced reads what <cp>-cakey-client records of the client CA it
// replaced: CAs, or nothing.
func readReplaced(key *corev1.Secret) []*x509.Certificate {
	replaced, err := certs.ParseCerts(data(key, replacedKey))
	if err != nil || slices.ContainsFunc(replaced, func(c *x509.Certificate) bool { return !c.IsCA }) {
		return nil
	}
	return replaced
}

// replacedBy is what a promotion records of the client CA it replaces: its
// certificate from <cp>-cakey-client, its key lost or not, while it is valid;
// where that Secret holds no CA's certificate but the staged CA's, the valid
// roots of the stored bundle other than the staged CA that are no request CAs,
// whatever their subject, since a client CA of the owner's own is not named as
// PKI's are; and nothing of a CA that expired. It never takes the staged CA: a
// CA recorded as its own predecessor would push the old one and the signer in
// use out of the bundle at once, and every node would be refused.
func (t *tenant) replacedBy(key *corev1.Secret, staged *x509.Certificate) []*x509.Certificate {
	valid := func(c *x509.Certificate) bool { return !t.now.Before(c.NotBefore) && t.now.Before(c.NotAfter) }
	if own, err := certs.ParseCerts(data(key, lodiav1alpha1.TLSCertKey)); err == nil && len(own) == 1 && own[0].IsCA && bytes.Equal(own[0].RawIssuer, own[0].RawSubject) && !own[0].Equal(staged) {
		if valid(own[0]) {
			return own
		}
		return nil
	}
	trusted, _ := certs.ParseCerts(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey))
	return slices.DeleteFunc(trusted, func(c *x509.Certificate) bool {
		_, isRequestCA := requestCAStamp(c)
		return !c.IsCA || !bytes.Equal(c.RawIssuer, c.RawSubject) || isRequestCA || c.Equal(staged) || !valid(c)
	})
}

// decide decides, among the objects of rot's credential, which drives the
// rotation, the one a Secret of that credential names with no final
// condition, and, with none, which starts one or takes the one under way
// over: the oldest candidate, an object of no final condition and no mark
// that no Secret names, created no earlier than the ControlPlane, that the
// admission policy checked, and, for a take-over, that asks for the same
// kubelet certificates. A start or a take-over is decided on a list read
// live, so that an object whose final condition or mark the cache does not
// show yet starts nothing.
func (r *Reconciler) decide(ctx context.Context, t *tenant, rot *rotation, objects []lodiav1alpha1.CredentialRotation) error {
	rot.objects = of(objects, rot.credential)
	candidate := func(o lodiav1alpha1.CredentialRotation) bool { return t.candidate(rot, o) }
	if t.findDriver(rot); rot.driver != nil || !slices.ContainsFunc(rot.objects, candidate) {
		return nil
	}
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

// readStaged reads the CA and the kubelet signer of <cp>-cakey-client-next: a
// root valid now, and an intermediate it signed that signs no further CA.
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

// clientCA writes <cp>-cakey-client, and returns the client CA the rest of the
// pass issues under: c, nil where its Secret cannot be read, or the staged CA.
// A staged CA the bundle has held unchanged for SignerPropagation takes c's
// place, whether c can sign or not, with what replacedBy finds of c recorded
// as the CA it replaced and the staged Secret's request: the first of the
// promotion's writes, from which <cp>-cakey-client alone holds the request. A
// pass that finds the staged CA's certificate there already, whatever the key
// beside it, finishes the promotion before it issues anything under it,
// writing the staged Secret's CA and key with the record and the request
// <cp>-cakey-client holds. Either pass first deletes a Secret an apply cannot
// overwrite, once read. The CA it replaced leaves the record once the
// time on the Secret has come and every kubeconfig PKI writes verifies under
// the client CA and has stood KubeconfigDrain since PKI last wrote it, while
// the bundle is stored, and at the promotion where nothing of it is recorded;
// the time then says when it left, and a promotion that recorded nothing
// writes Revoke into the request, since no old kubelet signer was kept. A
// client CA that cannot sign is not written.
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
			// The entry's time is kept to the second, so the change it records
			// may have come up to a second later.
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
	case rot.promoting && len(rot.replaced) == 0:
		held.distrust, held.revoke = t.now.UTC().Truncate(time.Second), true
	case content != nil && rot.staged == nil && len(rot.replaced) > 0 && t.bundleStored() && t.departs(c.Cert, held):
		rot.replaced = nil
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

// trustStaged adds the staged client CA and its kubelet signer to
// <cp>-client-ca as stored, where the client CA cannot sign and no other
// write of the bundle comes: the stored bundle is the one record of what the
// API servers trust, which a rotation adds to and never writes of its own
// making.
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

// bundleStored says whether <cp>-client-ca is stored with a certificate in it,
// as the pass read it or has written it since: the one record of what the
// running API servers trust from their files, which a rotation adds to and
// never writes of its own making.
func (t *tenant) bundleStored() bool {
	trusted, _ := certs.ParseCerts(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey))
	return len(trusted) > 0
}

// departs says whether the CA a promotion replaced leaves the bundle: q's
// time has come, and every kubeconfig PKI writes verifies under ca and has
// stood KubeconfigDrain since PKI last wrote it. It wakes the pass for the
// later of the two.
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

// drained is when KubeconfigDrain has passed since PKI last wrote any
// kubeconfig it writes, by their managed fields; false while one does not
// verify under ca.
func (t *tenant) drained(ca *x509.Certificate) (time.Time, bool) {
	var end time.Time
	for _, k := range t.kubeconfigs() {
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

// certify issues, with the new client CA's key, a certificate for each kubelet
// signer that the CA it replaced signed and that is still valid, found in
// <cp>-kubelet-signer, its record and the bundle: it ends certifiedFor and
// SignerPropagation after the pass, or at the signer's own end if that is
// sooner, so that no certificate of an old key outlives the trust it is meant
// to have, since nothing could end it sooner.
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

// promote ends a promotion once <cp>-cakey-client and <cp>-kubelet-signer hold
// the new CA and its signer: it deletes the staged Secret, and a signer of the
// old CA still pending with it. A failed write before leaves both for the
// next pass, which finishes the promotion.
func (r *Reconciler) promote(ctx context.Context, t *tenant) {
	for _, name := range []string{t.name(clientCANext), t.name(kubeletSignerNext)} {
		if r.remove(ctx, t, t.existing[name]) {
			delete(t.existing, name)
		}
	}
}

// stagedCA writes <cp>-cakey-client-next at the end of the pass, so that the
// next pass trusts what it holds: a new CA and its kubelet signer for the
// rotation the pass starts, each under a name of its own, with the request;
// or the stored ones with the request as the pass leaves it. A promotion has
// deleted it already, and one that holds no CA and signer PKI can use is
// deleted while no rotation starts.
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

// rotated is the rotation as the pass leaves the Secrets: the staged CA and
// its signer, the CA a promotion replaced and the request, read again from
// what the pass wrote, and whether it is under way.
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
	key := t.existing[t.name("cakey-"+clientCA)]
	left.request = readRequest(key)
	if left.staged != nil && !holdsStaged(key, left.staged) {
		left.request = readRequest(next)
	}
	left.replaced = readReplaced(key)
	left.underWay = left.staged != nil || len(left.replaced) > 0
	return left
}

// carriers names rot's credential, and the Secrets that carry the request of
// its rotation.
func (t *tenant) carriers(rot *rotation) (string, []string) {
	if rot.credential == lodiav1alpha1.RotationCredentialKubeconfigRequestCA {
		return "the request CA", []string{t.name("cakey-" + requestCA)}
	}
	return "the client CA", []string{t.name(clientCANext), t.name("cakey-" + clientCA)}
}

// unattended says whether a rotation of rot's credential is under way that no
// object drives.
func (t *tenant) unattended(rot *rotation) bool {
	left := t.rotated(rot)
	return left.underWay && !slices.ContainsFunc(rot.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.request.uid && !final(&o, t.cp)
	})
}

// rotationStatus is what PKI writes of a CredentialRotation's status.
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

// reportRotations writes the Ready of the objects of each credential.
func (r *Reconciler) reportRotations(ctx context.Context, t *tenant) error {
	var errs []error
	for _, rot := range t.rotations() {
		errs = append(errs, r.reportRotation(ctx, t, rot))
	}
	return errors.Join(errs...)
}

// reportRotation writes the Ready of each object of rot's credential with no
// final condition: the driver's from the Secrets as the pass leaves them;
// RecordLost to one decided before that no Secret of the credential names;
// and, to the others, the refusal that is theirs, or the wait of the one that
// would start a rotation the pass could not stage, or take one over that the
// pass could not record: on <cp>-cakey-client, whose key cannot be read, or on
// <cp>-cakey-kubeconfig-requests, which the pass does not write; a take-over
// whose write failed is the next pass's. Only an object that asks for other
// kubelet certificates than the rotation under way is refused for it. PKI
// marks an object before it writes it a final refusal, and the driver once a
// Secret names it.
func (r *Reconciler) reportRotation(ctx context.Context, t *tenant, rot *rotation) error {
	left := t.rotated(rot)
	what, carriers := t.carriers(rot)
	requests := rot.credential == lodiav1alpha1.RotationCredentialKubeconfigRequestCA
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
			key := t.name("cakey-" + clientCA)
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, "this object takes over the rotation of the client CA under way, which no object drives, once PKI can write it to "+key+", whose client CA's key cannot be read: put back the copy of "+key+" taken once it held replaced.crt, when the rotation read Prepared; CertificatesReady says what is missing", o)
		case left.underWay && (o.Spec.KubeletCertificates == lodiav1alpha1.KubeletCertificatesRevoke) != left.request.revoke:
			status = waiting(lodiav1alpha1.ReasonRotationInProgress, "a rotation of "+what+" is under way that asks for other kubelet certificates than this object; nothing is rotated for this object", o)
		default:
			continue
		}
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

// mark writes o's own UID into lodia.io/decided-uid under the resourceVersion
// the pass read, unless o carries a mark already; o takes the
// resourceVersion the write left, under which its status is written next.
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

// rotationWait says why the rotation does not move: the bundle was gone when
// the pass read it, whether the pass wrote it again or not, or the client CA
// cannot sign, which CertificatesReady names.
func (t *tenant) rotationWait() string {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	if !t.bundleFound {
		return bundle + " was gone or held no certificate when PKI read it: it is the one record of what the API servers trust, and a rotation adds to it and never writes one of its own; PKI writes it again from its records, or CertificatesReady says what to restore"
	}
	return "the client CA cannot sign; CertificatesReady says why"
}

// stageOf is where the client CA's rotation left stands for its driver o.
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
		if len(t.replacedBy(t.existing[t.name("cakey-"+clientCA)], left.staged.Cert)) == 0 {
			status.ready.Message += "; nothing of the old client CA is kept, since it expired or no valid certificate of it is known: " + rejoining("it anchored", "before the promotion")
		}
	case len(left.replaced) > 0:
		ca := t.cas[clientCA].Cert
		status.start = at(ca.NotBefore.Add(certs.Backdate))
		end, moved := t.drained(ca)
		if !moved {
			status.ready.Reason = lodiav1alpha1.ReasonPreparing
			status.ready.Message = fmt.Sprintf("the new client CA %s is the client CA; Lodia's kubeconfigs move to it", ca.Subject.CommonName)
			break
		}
		distrust := later(left.request.distrust, end)
		status.distrust = at(distrust)
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = fmt.Sprintf("everything Lodia issues is of the new client CA %s; both CAs are trusted until %s", ca.Subject.CommonName, distrust.UTC().Format(time.RFC3339))
		if left.request.revoke {
			status.ready.Message += ", when the old kubelet signers leave with the old CA: " + rejoining("one of them signed", "before then")
		}
	default:
		status.start = at(t.cas[clientCA].Cert.NotBefore.Add(certs.Backdate))
		if !left.request.distrust.IsZero() {
			status.distrust = at(left.request.distrust)
		}
		stamp, owed, _ := t.trustOwed(bundle)
		published, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation])
		pending := t.keepsAnOldRoot(bundle)
		if err == nil && published.After(stamp) && !owed && !pending {
			status.completion = at(published)
			status.ready = metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "nothing trusts the old client CA; kubelet certificates issued before work until their kubelets renew them, thirty days at most"}
			if left.request.revoke {
				status.ready.Message = "nothing trusts the old client CA or the kubelet signers it signed; every node whose certificate one of them signed joins again by " + rejoin + ", and spec.health.holdControllerManager goes back to true once they have"
			}
			break
		}
		gone, with := "has left "+t.secret(lodiav1alpha1.ClientCASecret), " with"
		if pending {
			gone, with = "is off the record and leaves "+t.secret(lodiav1alpha1.ClientCASecret)+" at PKI's next write of it", ", with"
		}
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old client CA " + gone + "; " + t.checkState()
		if left.request.revoke {
			status.ready.Message = "the old client CA " + gone + with + " the old kubelet signers: " + rejoining("one of them signed", "if it is not") + "; " + t.checkState()
		}
	}
	return status
}

// requestStageOf is where the request CA's rotation left stands for its
// driver o: it waits while the bundle is gone or the client CA cannot sign,
// since PKI then writes no request CA and adds none to the bundle; it is
// Preparing until the bundle holds the new request CA, Prepared while the
// time on its Secret has not come, and Completing until neither the bundle
// nor the Secret's record holds a request CA issued before it and the
// tenant's ConfigMap holds the bundle. A renewal drops the time, after which
// the times are the ones the status holds.
func (t *tenant) requestStageOf(o *lodiav1alpha1.CredentialRotation, left rotated) rotationStatus {
	if !t.bundleStored() || t.cas[clientCA] == nil {
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
	}
	bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	name := t.name("cakey-" + requestCA)
	s := t.existing[name]
	ca := readRequestCA(s).Cert
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse}, start: o.Status.StartTime, distrust: o.Status.DistrustTime}
	_, timed := s.Data[rotationDistrustTimeKey]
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
		stamp, owed, _ := t.trustOwed(bundle)
		published, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation])
		if err == nil && published.After(stamp) && !owed {
			status.completion = &metav1.Time{Time: published.UTC()}
			status.ready = metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "nothing trusts the old request CAs: every KubeconfigRequest certificate signed before the start is refused, and " + signs}
			break
		}
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old request CAs have left " + bundle.Name + ": every KubeconfigRequest certificate signed before the start is refused once the API servers have loaded it, about a minute after its write, and a stream such a certificate opened ends with the API server's roll; " + signs + "; " + t.checkState()
	}
	return status
}

// copyLost is the RecordLost of o, a copy made under another UID of an
// object PKI decided, which drives nothing whatever its credential's Secrets
// name.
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

// keepsAnOldRoot says whether bundle holds a self-issued certificate but the
// client CA and the request CAs: a CA a rotation replaced, which a failed write
// of the pass that took it off the record left there.
func (t *tenant) keepsAnOldRoot(bundle *corev1.Secret) bool {
	trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
	return slices.ContainsFunc(trusted, func(c *x509.Certificate) bool {
		_, isRequestCA := requestCAStamp(c)
		return bytes.Equal(c.RawIssuer, c.RawSubject) && !isRequestCA && !c.Equal(t.cas[clientCA].Cert)
	})
}

// rejoin is how a node whose certificate the API server refuses comes back:
// its kubelet presents that certificate until it expires, running or
// restarted, and then, restarted since its join, needs the bootstrap
// kubeconfig kubeadm join deletes; one not restarted since asks with the join
// token it started with, which brings the node back only while that token
// is valid and if its new certificate is signed before the kubelet exits.
const rejoin = "a token from kubeadm token create, then kubeadm reset and kubeadm join on the node"

// rejoining is what a rotation that ends the trust of nodes asks of the
// ControlPlane's owner, where it revokes the old kubelet signers or keeps
// nothing of the old client CA: Health holds the controller manager, which
// signs the certificates of the nodes that join again, while most nodes are
// silent, as those nodes are.
func rejoining(which, when string) string {
	return "every node whose certificate " + which + " is refused until it joins again, by " + rejoin + "; while those are most of the nodes Health holds the controller manager, which signs the certificates of the nodes that join, so set spec.health.holdControllerManager to false " + when + ", and back to true once they have joined"
}

// checkState says what the check of the tenant's ConfigMap waits for, from
// the pass's trust.
func (t *tenant) checkState() string {
	if t.check != "" {
		return t.check
	}
	return "the API server rolls for the bundle's stamp, and then PKI checks the tenant's " + metav1.NamespaceSystem + "/" + trustConfigMap + " once APIServerReady is True"
}

// applyRotation writes status to o under the resourceVersion the pass read
// it at, and only on a change.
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

// waitRotations writes reason to every object of cp with no final
// condition, where PKI's pass returns before it acts; cp is nil where no
// ControlPlane of the name exists.
func (r *Reconciler) waitRotations(ctx context.Context, cp *lodiav1alpha1.ControlPlane, objects []lodiav1alpha1.CredentialRotation, reason, message string) error {
	var errs []error
	for i := range objects {
		if o := &objects[i]; !final(o, cp) {
			errs = append(errs, r.applyRotation(ctx, o, waiting(reason, message, o)))
		}
	}
	return errors.Join(errs...)
}

// controlPlaneGone writes ControlPlaneNotFound to the objects that name a
// ControlPlane the cache does not hold, but those that read it already, once
// the API server confirms it is gone: the reason freezes an object's spec
// until PKI writes another.
func (r *Reconciler) controlPlaneGone(ctx context.Context, key types.NamespacedName) error {
	objects, err := rotationsIn(ctx, r.Client, key.Namespace, key.Name)
	objects = slices.DeleteFunc(objects, func(o lodiav1alpha1.CredentialRotation) bool {
		ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
		return final(&o, nil) || ready != nil && ready.Reason == lodiav1alpha1.ReasonControlPlaneNotFound
	})
	if err != nil || len(objects) == 0 {
		return err
	}
	if err := r.Reader.Get(ctx, key, &lodiav1alpha1.ControlPlane{}); !apierrors.IsNotFound(err) {
		return err
	}
	return r.waitRotations(ctx, nil, objects, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+key.Name+" in this namespace")
}

// rotationNote is what CertificatesReady's True message adds for each
// credential while a rotation of it is under way that no object drives: it
// runs to its end from the Secrets, and one that revokes the old kubelet
// signers says what that asks.
func (t *tenant) rotationNote() string {
	var note strings.Builder
	for _, rot := range t.rotations() {
		if !t.unattended(rot) {
			continue
		}
		what, carriers := t.carriers(rot)
		note.WriteString("; a rotation of " + what + " is under way that no CredentialRotation drives: it runs to its end from " + strings.Join(carriers, " and "))
		if t.rotated(rot).request.revoke {
			note.WriteString(", and the old kubelet signers leave with the old CA: " + rejoining("one of them signed", "before then"))
		}
	}
	return note.String()
}
