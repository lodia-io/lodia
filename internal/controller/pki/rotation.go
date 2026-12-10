// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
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
// UID, when the old client CA leaves the bundle, and Revoke.
type request struct {
	uid types.UID
	// distrust is zero where the Secret holds no time that parses, which only
	// a hand edit leaves, and which counts as one that has come.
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

// rotation is the rotation of a ControlPlane's client CA: what the pass found
// and what it does.
type rotation struct {
	// objects are the ControlPlane's CredentialRotations of the client CA.
	objects []lodiav1alpha1.CredentialRotation
	// staged and stagedSigner are the CA and the kubelet signer
	// <cp>-cakey-client-next holds, nil unless both can be used, and next the
	// request it carries; held is the request <cp>-cakey-client carries.
	staged, stagedSigner *certs.Certificate
	next, held           request
	// replaced is the client CA a promotion replaced, which <cp>-cakey-client
	// records under replacedKey until it leaves the bundle.
	replaced *x509.Certificate
	// promotion is when the staged CA takes the client CA's place once the
	// bundle holds it; promoting says the pass promotes it, or finishes a
	// promotion a restart or a failed write left.
	promotion time.Time
	promoting bool
	// certified are the old kubelet signers the new client CA certified in the
	// pass that promotes it.
	certified []*x509.Certificate
	// driver is the object a Secret names, with no final condition; starter
	// is the object whose rotation the pass would stage, and stage says it
	// does.
	driver, starter *lodiav1alpha1.CredentialRotation
	stage           bool
}

// request is the rotation's request: the staged Secret's while it holds a
// staged CA, <cp>-cakey-client's otherwise.
func (r *rotation) request() request {
	if r.staged != nil && !r.promoting {
		return r.next
	}
	return r.held
}

// underWay says whether a rotation is under way: from its staging until the
// old client CA has left the bundle.
func (r *rotation) underWay() bool {
	return r.staged != nil || r.replaced != nil
}

// final says whether o's Ready is one PKI writes nothing over.
func final(o *lodiav1alpha1.CredentialRotation) bool {
	c := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return c != nil && (c.Status == metav1.ConditionTrue || c.Reason == lodiav1alpha1.ReasonRotationInProgress || c.Reason == lodiav1alpha1.ReasonPolicyNotEnforced)
}

// rotationsOf lists the CredentialRotations of the client CA that name the
// ControlPlane, from the manager's cache, which holds the kind whole.
func (r *Reconciler) rotationsOf(ctx context.Context, namespace, name string) ([]lodiav1alpha1.CredentialRotation, error) {
	var list lodiav1alpha1.CredentialRotationList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Items, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.Spec.ControlPlaneRef.Name != name || o.Spec.Credential != lodiav1alpha1.RotationCredentialClientCA
	}), nil
}

// readRotation reads the rotation from <cp>-cakey-client-next and
// <cp>-cakey-client as the pass found them, and decides which object drives
// it or starts one.
func (t *tenant) readRotation(objects []lodiav1alpha1.CredentialRotation) {
	rot := &t.rotation
	rot.objects = objects
	next := t.existing[t.name(clientCANext)]
	rot.staged, rot.stagedSigner = t.readStaged(next)
	rot.next = readRequest(next)
	key := t.existing[t.name("cakey-"+clientCA)]
	rot.held = readRequest(key)
	if replaced, err := certs.ParseCerts(data(key, replacedKey)); err == nil && len(replaced) == 1 && replaced[0].IsCA {
		rot.replaced = replaced[0]
	}
	q := rot.request()
	for i := range objects {
		if o := &objects[i]; q.uid != "" && o.UID == q.uid && !final(o) {
			rot.driver = o
		}
	}
	if rot.driver != nil || rot.underWay() {
		return
	}
	for i := range objects {
		o := &objects[i]
		if final(o) || o.UID == rot.next.uid || o.UID == rot.held.uid {
			continue
		}
		if rot.starter == nil || older(o, rot.starter) {
			rot.starter = o
		}
	}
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
// pass issues under. A staged CA the bundle has held unchanged for
// SignerPropagation takes c's place, with c recorded as the CA it replaced and
// the staged Secret's request: the first of the promotion's writes, which a
// pass that finds the staged CA there already finishes before it issues
// anything under it. The CA it replaced leaves the record once the time on the
// Secret has come and every kubeconfig PKI writes verifies under the client CA
// and has stood KubeconfigDrain since PKI last wrote it, while the bundle is
// stored; the time then says when it left.
func (r *Reconciler) clientCA(ctx context.Context, t *tenant, name string, key *corev1.Secret, c *certs.Certificate) (*certs.Certificate, error) {
	rot := &t.rotation
	content := map[string][]byte{lodiav1alpha1.TLSCertKey: key.Data[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: key.Data[lodiav1alpha1.TLSPrivateKeyKey]}
	held := rot.held
	if staged := rot.staged; staged != nil {
		bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
		trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
		if slices.ContainsFunc(trusted, staged.Cert.Equal) && slices.ContainsFunc(trusted, rot.stagedSigner.Cert.Equal) {
			// The entry's time is kept to the second, so the change it records
			// may have come up to a second later.
			rot.promotion = appliedAt(bundle).Add(time.Second + r.SignerPropagation)
		}
		switch {
		case staged.Cert.Equal(c.Cert):
			rot.promoting = true
		case !rot.promotion.IsZero() && !t.now.Before(rot.promotion):
			var err error
			if content, err = tlsContent(staged); err != nil {
				return nil, err
			}
			rot.promoting, rot.replaced, c = true, c.Cert, staged
		case !rot.promotion.IsZero():
			t.wakeAt(rot.promotion)
		default:
			t.wakeAt(t.now.Add(r.SignerPropagation))
		}
		if rot.promoting {
			held = rot.next
		}
	}
	if d := rot.driver; d != nil && rot.underWay() {
		start := c.Cert.NotBefore.Add(certs.Backdate)
		if rot.staged != nil && !rot.promoting {
			rot.next = rot.next.lowered(rot.staged.Cert.NotBefore.Add(certs.Backdate), d.Spec.GracePeriodSeconds)
		} else {
			held = held.lowered(start, d.Spec.GracePeriodSeconds)
		}
	}
	if rot.staged == nil && rot.replaced != nil && t.bundleStored() && t.departs(c.Cert, held) {
		rot.replaced = nil
		held.distrust = t.now.UTC().Truncate(time.Second)
	}
	if rot.replaced != nil {
		pem, err := certs.CertPEM(rot.replaced)
		if err != nil {
			return nil, err
		}
		content[replacedKey] = pem
	}
	held.into(content)
	rot.held = held
	rot.stage = rot.starter != nil && !rot.underWay() && t.bundleStored()
	r.applyExactly(ctx, t, name, content)
	return c, nil
}

// bundleStored says whether <cp>-client-ca was stored with a certificate in it
// when the pass read it: the one record of what the running API servers trust
// from their files, which a rotation adds to and never writes of its own
// making.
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
	old := t.rotation.replaced
	if old == nil {
		return nil, nil
	}
	stored := t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]
	var signers []*x509.Certificate
	for _, pem := range [][]byte{data(stored, lodiav1alpha1.TLSCertKey), data(stored, replacedKey), data(bundle, lodiav1alpha1.CACertKey)} {
		list, _ := certs.ParseCerts(pem)
		for _, c := range list {
			if c.IsCA && c.MaxPathLenZero && certs.Verify(c, old, t.now) == nil && !slices.ContainsFunc(signers, c.Equal) {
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
		r.remove(ctx, t, t.existing[name])
		if t.writeErr == nil {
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
	rot := &t.rotation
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
		if s != nil && !overwritable(s) {
			r.remove(ctx, t, s)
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
// what the pass wrote.
type rotated struct {
	staged, stagedSigner *certs.Certificate
	replaced             *x509.Certificate
	request              request
}

func (t *tenant) rotated() rotated {
	var left rotated
	next := t.existing[t.name(clientCANext)]
	left.staged, left.stagedSigner = t.readStaged(next)
	key := t.existing[t.name("cakey-"+clientCA)]
	left.request = readRequest(key)
	if left.staged != nil {
		left.request = readRequest(next)
	}
	if replaced, err := certs.ParseCerts(data(key, replacedKey)); err == nil && len(replaced) == 1 && replaced[0].IsCA {
		left.replaced = replaced[0]
	}
	return left
}

// unattended says whether a rotation is under way that no object drives.
func (t *tenant) unattended() bool {
	left := t.rotated()
	return (left.staged != nil || left.replaced != nil) && !slices.ContainsFunc(t.rotation.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.request.uid && !final(&o)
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

// reportRotations writes the Ready of each object with no final condition
// that the pass decided: the driver's from the Secrets as the pass leaves
// them, and the wait of an object that would start a rotation the pass could
// not stage.
func (r *Reconciler) reportRotations(ctx context.Context, t *tenant) error {
	rot := &t.rotation
	left := t.rotated()
	var errs []error
	for i := range rot.objects {
		o := &rot.objects[i]
		if final(o) {
			continue
		}
		var status rotationStatus
		switch {
		case o.UID == left.request.uid:
			status = t.stageOf(o, left)
		case o == rot.starter && !rot.stage:
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
		default:
			continue
		}
		errs = append(errs, r.applyRotation(ctx, o, status))
	}
	return errors.Join(errs...)
}

// rotationWait says why the rotation does not move: the bundle is gone, or
// the client CA cannot sign, which CertificatesReady names.
func (t *tenant) rotationWait() string {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	if !t.bundleStored() {
		return bundle + " is gone or holds no certificate: it is the one record of what the API servers trust, and a rotation adds to it and never writes one of its own; PKI writes it again from its records, or CertificatesReady says what to restore"
	}
	return "the client CA cannot sign; CertificatesReady says why"
}

// stageOf is where the rotation left stands for its driver o.
func (t *tenant) stageOf(o *lodiav1alpha1.CredentialRotation, left rotated) rotationStatus {
	bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	if trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey)); len(trusted) == 0 || t.cas[clientCA] == nil {
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
	}
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse}}
	ca := t.cas[clientCA].Cert
	at := func(c time.Time) *metav1.Time { return &metav1.Time{Time: c.UTC()} }
	switch {
	case left.staged != nil:
		status.start = at(left.staged.Cert.NotBefore.Add(certs.Backdate))
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
		if slices.ContainsFunc(trusted, left.staged.Cert.Equal) && slices.ContainsFunc(trusted, left.stagedSigner.Cert.Equal) {
			status.ready.Message = fmt.Sprintf("%s trusts the new client CA %s and its kubelet signer; the new CA takes the old one's place once the bundle has held both unchanged long enough for every API server to trust them", t.secret(lodiav1alpha1.ClientCASecret), left.staged.Cert.Subject.CommonName)
			if !t.rotation.promotion.IsZero() {
				status.ready.Message = fmt.Sprintf("%s trusts the new client CA %s and its kubelet signer; the new CA takes the old one's place at %s", t.secret(lodiav1alpha1.ClientCASecret), left.staged.Cert.Subject.CommonName, t.rotation.promotion.UTC().Format(time.RFC3339))
			}
		} else {
			status.ready.Message = fmt.Sprintf("the new client CA %s and its kubelet signer are staged in %s; %s trusts them next", left.staged.Cert.Subject.CommonName, t.name(clientCANext), t.secret(lodiav1alpha1.ClientCASecret))
		}
	case left.replaced != nil:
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
	default:
		status.start = at(ca.NotBefore.Add(certs.Backdate))
		if !left.request.distrust.IsZero() {
			status.distrust = at(left.request.distrust)
		}
		stamp, owed, _ := t.trustOwed(bundle)
		published, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation])
		if err == nil && published.After(stamp) && !owed {
			status.completion = at(published)
			status.ready = metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "nothing trusts the old client CA; kubelet certificates issued before work until their kubelets renew them, thirty days at most"}
			break
		}
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old client CA has left " + t.secret(lodiav1alpha1.ClientCASecret) + "; " + t.checkState()
	}
	return status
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

// waitRotations writes reason to every object of the ControlPlane with no
// final condition, where PKI's pass returns before it acts.
func (r *Reconciler) waitRotations(ctx context.Context, objects []lodiav1alpha1.CredentialRotation, reason, message string) error {
	var errs []error
	for i := range objects {
		if o := &objects[i]; !final(o) {
			errs = append(errs, r.applyRotation(ctx, o, waiting(reason, message, o)))
		}
	}
	return errors.Join(errs...)
}

// controlPlaneGone writes ControlPlaneNotFound to the objects that name a
// ControlPlane the cache does not hold, once the API server confirms it is
// gone: the reason freezes an object's spec until PKI writes another.
func (r *Reconciler) controlPlaneGone(ctx context.Context, key types.NamespacedName) error {
	objects, err := r.rotationsOf(ctx, key.Namespace, key.Name)
	if err != nil || !slices.ContainsFunc(objects, func(o lodiav1alpha1.CredentialRotation) bool { return !final(&o) }) {
		return err
	}
	if err := r.Reader.Get(ctx, key, &lodiav1alpha1.ControlPlane{}); !apierrors.IsNotFound(err) {
		return err
	}
	return r.waitRotations(ctx, objects, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+key.Name+" in this namespace")
}

// rotationNote is what CertificatesReady's True message adds while a rotation
// is under way that no object drives: it runs to its end from the Secrets.
func (t *tenant) rotationNote() string {
	if !t.unattended() {
		return ""
	}
	return "; a rotation of the client CA is under way that no CredentialRotation drives: it runs to its end from " + strings.Join([]string{t.name(clientCANext), t.name("cakey-" + clientCA)}, " and ")
}
