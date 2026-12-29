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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
)

const rotationDistrustTimeKey = "rotation-distrust-time"

// request is what a Secret records of the object that asked for its rotation
// (docs/decisions/rotations-run-from-secrets.md).
type request struct {
	uid types.UID
	// distrust is when the old credential leaves. A time that does not parse, as after an edit by hand, is zero and has come.
	// The request CA's Secret has none at all after a renewal, which is no rotation.
	distrust time.Time
}

func readRequest(s *corev1.Secret) request {
	q := request{uid: types.UID(data(s, rotationUIDKey))}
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
	// held is the request on the request CA's Secret.
	held request
	// open says that a rotation is under way, and ends that its time has come, so that the old request CAs leave.
	open, ends bool
	// driver is the object that a Secret names, unless it is final, or that takes the rotation over.
	// Without one, starter is the object that may start a rotation, and stage says that the run starts it.
	driver, starter *lodiav1alpha1.CredentialRotation
	takeOver, stage bool
	// unenforced says, by UID, why the admission policy may not have checked a candidate.
	unenforced map[types.UID]string
}

// final says whether o drives no rotation any more: it is Completed, refused for good, or older than its ControlPlane.
// RecordLost is not final, since the Secret may come back.
// The creation times tell an older one, also where its status is lost, and PKI still writes ControlPlaneNotFound to it.
func final(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	refused := o.Spec.Credential == lodiav1alpha1.RotationCredentialKubeconfigRequestCA && says(o, lodiav1alpha1.ReasonRotationInProgress)
	return refused || c != nil && (c.Status == metav1.ConditionTrue || c.Reason == lodiav1alpha1.ReasonPolicyNotEnforced) || predates(o, cp)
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
		return nil, fmt.Errorf("list the CredentialRotations: %w", err)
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

func (t *tenant) readRotation() {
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

// requestCA decides which request CA the run writes at its end, and the request beside it.
func (r *Part) requestCA(t *tenant, s *corev1.Secret, stored *certs.Certificate) error {
	rot := &t.requestRotation
	if stored != nil {
		_, timed := s.Data[rotationDistrustTimeKey]
		// By the time on the Secret as the run found it.
		// That is written after the bundle, so a new time, by a lowered grace or another driver, is stored first and the next run acts on it.
		rot.ends = timed && rot.held.come(t.now)
	}
	q := rot.held
	if rot.takeOver {
		q.uid = rot.driver.UID
	}
	if d := rot.driver; d != nil && rot.open {
		q = q.lowered(stored.Cert.NotBefore.Add(certs.Backdate), d.Spec.GracePeriodSeconds)
	}
	rot.stage = rot.starter != nil && !rot.open && t.bundleStored()
	t.requests = stored
	switch {
	case rot.stage:
		ca, err := certs.NewCA(stamp(requestCA+"-ca", t.now), t.now, r.LeafLifetime)
		if err != nil {
			return err
		}
		t.requests = ca
		q = request{uid: rot.starter.UID, distrust: ca.Cert.NotBefore.Add(certs.Backdate + time.Duration(ptr.Deref(rot.starter.Spec.GracePeriodSeconds, 0))*time.Second)}
	case stored == nil || !t.now.Before(certs.RenewalTime(stored.Cert)):
		ca, err := certs.NewCA(stamp(requestCA+"-ca", t.now), t.now, r.LeafLifetime)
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

// decide finds the object that drives the rotation, or else the oldest that may start one or take it over
// (docs/decisions/rotations-run-from-secrets.md).
func (r *Part) decide(ctx context.Context, t *tenant, rot *rotation, objects []lodiav1alpha1.CredentialRotation) error {
	rot.objects = of(objects, rot.credential)
	candidate := func(o lodiav1alpha1.CredentialRotation) bool { return t.candidate(rot, o) }
	if t.findDriver(rot); rot.driver != nil || !slices.ContainsFunc(rot.objects, candidate) {
		return nil
	}
	// Listed live, since a rotation that has started cannot be undone.
	live, err := rotationsIn(ctx, r.Reader, t.cp.Namespace, t.cp.Name)
	if err != nil {
		return err
	}
	rot.objects = of(live, rot.credential)
	if t.findDriver(rot); rot.driver != nil {
		return nil
	}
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
		case oldest == nil || older(o, oldest):
			oldest = o
		}
	}
	switch {
	case oldest == nil:
	case rot.open:
		rot.driver, rot.takeOver = oldest, true
	default:
		rot.starter = oldest
	}
	return nil
}

func (t *tenant) findDriver(rot *rotation) {
	rot.driver = nil
	q := rot.held
	for i := range rot.objects {
		if o := &rot.objects[i]; q.uid != "" && o.UID == q.uid && !final(o, t.cp) {
			rot.driver = o
		}
	}
}

func (t *tenant) candidate(rot *rotation, o lodiav1alpha1.CredentialRotation) bool {
	return !final(&o, t.cp) && !marked(&o) && o.UID != rot.held.uid
}

func older(a, b *lodiav1alpha1.CredentialRotation) bool {
	return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name)) < 0
}

// bundleStored is asked before a rotation starts and before the old client CA leaves: the bundle is the one record of what the API servers trust
// (docs/decisions/lost-keys-are-put-back.md).
// The old request CAs leave at their time also where it is lost.
func (t *tenant) bundleStored() bool {
	trusted, _ := certs.ParseCerts(data(t.existing[t.secret(lodiav1alpha1.ClientCASecret)], lodiav1alpha1.CACertKey))
	return len(trusted) > 0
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

func (t *tenant) unattended(rot *rotation) bool {
	request, underWay := t.requestRotationOf(t.existing[t.name("cakey-"+requestCA)])
	return underWay && !slices.ContainsFunc(rot.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == request.uid && !final(&o, t.cp)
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

func (r *Part) reportRotation(ctx context.Context, t *tenant, rot *rotation) error {
	secret := t.name("cakey-" + requestCA)
	left, underWay := t.requestRotationOf(t.existing[secret])
	const what = "the request CA"
	// By the Secrets as the run leaves them.
	// An object that was marked before one names it would be lost if that write failed.
	driver := slices.IndexFunc(rot.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.uid && !final(&o, t.cp)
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
			status = waiting(lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+t.cp.Name+" was created at "+t.cp.CreationTimestamp.UTC().Format(time.RFC3339)+", after this object, so this object rotates nothing: create another if a credential of this ControlPlane has to be rotated", o)
		case i == driver:
			status = t.requestStageOf(o, left, underWay)
		case rot.unenforced[o.UID] != "":
			status = waiting(lodiav1alpha1.ReasonPolicyNotEnforced, "Lodia cannot tell whether the admission policy "+lodiav1alpha1.CredentialRotationPolicy+" checked this object: "+rot.unenforced[o.UID]+"; nothing is rotated for it, create another object once the policy is in place", o)
		// Some Secret names it, so its record is not lost.
		case readRequest(t.existing[secret]).uid == o.UID:
			continue
		case marked(o) && rot.open:
			mark = false
			status = waiting(lodiav1alpha1.ReasonRecordLost, "Lodia's record of this object is lost; a rotation of "+what+" is under way and runs to its end, whatever becomes of this object", o)
		case marked(o) && string(o.UID) != o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]:
			mark = false
			// Mostly the copy of a finished rotation, as a restore of the management cluster makes it.
			status = waiting(lodiav1alpha1.ReasonRecordLost, "this object is a copy of one that Lodia has acted on already (UID "+o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]+"), so it rotates nothing: create another only if the credential still has to be rotated", o)
		case marked(o):
			mark = false
			status = waiting(lodiav1alpha1.ReasonRecordLost, "Lodia has already acted on this object, and no Secret records its rotation any more, so it rotates nothing more: create another if the credential still has to be rotated", o)
		case driver >= 0:
			status = waiting(lodiav1alpha1.ReasonRotationInProgress, "CredentialRotation "+rot.objects[driver].Name+" is rotating "+what+" already, so this object rotates nothing: create another once that one is Ready, if the credential still has to be rotated then", o)
		case o == rot.starter && !rot.stage:
			mark = false
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, t.rotationWait(), o)
		// A take-over whose write failed is made again by the next run.
		case o == rot.driver && rot.takeOver:
			if t.requests != nil {
				continue
			}
			mark = false
			status = waiting(lodiav1alpha1.ReasonWaitingForCertificates, "this object takes over the rotation of the request CA under way, which no object drives, once Lodia can write it to "+secret+": "+t.rotationWait(), o)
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

// mark leaves o as its write left it, which the cache may not show yet when the status is written next.
func (r *Part) mark(ctx context.Context, o *lodiav1alpha1.CredentialRotation) error {
	if marked(o) {
		return nil
	}
	read := o.DeepCopy()
	if o.Annotations == nil {
		o.Annotations = map[string]string{}
	}
	o.Annotations[lodiav1alpha1.DecidedUIDAnnotation] = string(o.UID)
	if err := r.Patch(ctx, o, client.MergeFromWithOptions(read, client.MergeFromWithOptimisticLock{}), client.FieldOwner(contract.BuilderFieldManager)); err != nil {
		return fmt.Errorf("mark CredentialRotation %s: %w", o.Name, consistency.Locked(err))
	}
	return nil
}

func (t *tenant) rotationWait() string {
	bundle := t.secret(lodiav1alpha1.ClientCASecret)
	if !t.bundleFound {
		return "Secret " + bundle + " was gone or held no certificate: the rotation waits until Lodia has written it again; if it cannot, CertificatesReady says what to restore"
	}
	return "the client CA cannot sign; CertificatesReady says why"
}

func (t *tenant) requestStageOf(o *lodiav1alpha1.CredentialRotation, left request, underWay bool) rotationStatus {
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
		if !left.distrust.IsZero() {
			status.distrust = &metav1.Time{Time: left.distrust.UTC()}
		}
	}
	trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
	const refused = ": kubeconfigs issued before the rotation started are refused about a minute after that, and the streams that they hold open end when the API servers restart"
	switch {
	case timed && !slices.ContainsFunc(trusted, ca.Equal):
		status.ready.Reason = lodiav1alpha1.ReasonPreparing
		status.ready.Message = "the new request CA " + ca.Subject.CommonName + " is written to " + name + "; " + bundle.Name + " trusts it next, and then it signs every new KubeconfigRequest"
	case timed && !left.come(t.now):
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = "the new request CA " + ca.Subject.CommonName + " signs every new KubeconfigRequest; the old ones are trusted until " + left.distrust.UTC().Format(time.RFC3339) + refused
	case underWay && !predecessorIn(data(bundle, lodiav1alpha1.CACertKey), ca):
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old request CAs have left " + bundle.Name + refused
	case underWay:
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old request CAs leave " + bundle.Name + " next" + refused
	default:
		if t.tenantFollows(bundle) {
			status.completion = &metav1.Time{Time: t.now.UTC()}
			status.ready = metav1.Condition{Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "nothing trusts the old request CAs: every KubeconfigRequest certificate signed before the start is refused, and a new KubeconfigRequest is signed by the new request CA " + ca.Subject.CommonName}
			break
		}
		status.ready.Reason = lodiav1alpha1.ReasonCompleting
		status.ready.Message = "the old request CAs have left " + bundle.Name + refused + "; " + t.rotationEnd()
	}
	return status
}

// absentGrace is what gracePeriodSeconds counts as where an object that may have one names none.
const absentGrace int64 = 25 * 60 * 60

// queue are the objects of one credential, of which those that its record does not name yet wait for their turn
// (docs/decisions/rotations-run-from-secrets.md).
type queue struct {
	objects []lodiav1alpha1.CredentialRotation
	// unenforced says, by UID, why the admission policy may not have checked an object that waits.
	unenforced map[types.UID]string
	// wish is what those that wait ask for, and nil while none does.
	wish *wish
	// lowest is the shortest grace that one of them, or of those under way, names.
	lowest *int64
}

func (r *Part) readQueue(ctx context.Context, t *tenant, rec record, credential lodiav1alpha1.RotationCredential, objects []lodiav1alpha1.CredentialRotation) (queue, error) {
	q := queue{objects: of(objects, credential), unenforced: map[types.UID]string{}}
	waits := func(o lodiav1alpha1.CredentialRotation) bool {
		return !final(&o, t.cp) && !marked(&o) && !slices.Contains(rec.uids, o.UID)
	}
	if slices.ContainsFunc(q.objects, waits) {
		// Listed live, since a rotation that has started cannot be undone.
		live, err := rotationsIn(ctx, r.Reader, t.cp.Namespace, t.cp.Name)
		if err != nil {
			return q, err
		}
		q.objects = of(live, credential)
	}
	var named, waiting []*lodiav1alpha1.CredentialRotation
	for i := range q.objects {
		o := &q.objects[i]
		switch {
		case waits(*o):
			why, err := unenforced(ctx, r.Reader, lodiav1alpha1.CredentialRotationPolicy, "the object", o.CreationTimestamp.Time, r.PolicyGrace)
			if err != nil {
				return q, err
			}
			if why != "" {
				q.unenforced[o.UID] = why
				continue
			}
			waiting = append(waiting, o)
		case !final(o, t.cp) && slices.Contains(rec.uids, o.UID):
			named = append(named, o)
		}
	}
	q.ask(named, waiting)
	return q, nil
}

// ask has one first write serve every object that waits, with the strictest kubeletCertificates and the shortest grace among them.
// It also names the objects before them that are not Completed yet.
func (q *queue) ask(named, waiting []*lodiav1alpha1.CredentialRotation) {
	for _, o := range named {
		// One that is Completing has had its grace: the rotation under way is of others.
		if !says(o, lodiav1alpha1.ReasonCompleting) {
			q.lowest = shorter(q.lowest, graceOf(o))
		}
	}
	if len(waiting) == 0 {
		return
	}
	q.wish = &wish{}
	for _, o := range waiting {
		grace, revoke, anew := graceOf(o), revokes(o), !says(o, lodiav1alpha1.ReasonRotationInProgress)
		q.wish.uids = append(q.wish.uids, o.UID)
		q.wish.revoke = q.wish.revoke || revoke
		q.wish.grace = shorter(q.wish.grace, grace)
		q.wish.anew = q.wish.anew || anew
		q.wish.anewAtOnce = q.wish.anewAtOnce || anew && revoke && *grace == 0
	}
	q.lowest = shorter(q.lowest, q.wish.grace)
	for _, o := range named {
		q.wish.uids = append(q.wish.uids, o.UID)
	}
}

func says(o *lodiav1alpha1.CredentialRotation, reason string) bool {
	ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return ready != nil && ready.Reason == reason
}

func revokes(o *lodiav1alpha1.CredentialRotation) bool {
	return o.Spec.KubeletCertificates == lodiav1alpha1.KubeletCertificatesRevoke
}

// graceOf is nil where nothing waits for a grace.
func graceOf(o *lodiav1alpha1.CredentialRotation) *int64 {
	switch {
	case o.Spec.Credential == lodiav1alpha1.RotationCredentialClientCA && !revokes(o):
		return nil
	case o.Spec.GracePeriodSeconds == nil:
		return new(absentGrace)
	}
	return o.Spec.GracePeriodSeconds
}

func shorter(a, b *int64) *int64 {
	if a == nil || b != nil && *b < *a {
		return b
	}
	return a
}

// standing is how a credential stands after a run, by the Secrets as the run leaves them: what a failed write would have changed does not count.
type standing struct {
	// what names the credential in a message.
	what string
	left record
	// waits is what an object that the record names waits for, and stalled why one that it does not name has not started, empty where the next run starts it.
	waits   func(o *lodiav1alpha1.CredentialRotation) rotationStatus
	stalled func(o *lodiav1alpha1.CredentialRotation) (reason, message string)
}

func (r *Part) reportQueue(ctx context.Context, t *tenant, q *queue, s standing) error {
	var errs []error
	for i := range q.objects {
		o := &q.objects[i]
		var status rotationStatus
		mark := false
		switch copied := o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]; {
		case final(o, nil):
			continue
		case predates(o, t.cp):
			if marked(o) && says(o, lodiav1alpha1.ReasonControlPlaneNotFound) {
				continue
			}
			mark, status = true, waiting(lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+t.cp.Name+" was created at "+t.cp.CreationTimestamp.UTC().Format(time.RFC3339)+", after this object, so this object rotates nothing: create another if a credential of this ControlPlane has to be rotated", o)
		case slices.Contains(s.left.uids, o.UID):
			mark, status = true, s.waits(o)
			if says(o, lodiav1alpha1.ReasonCompleting) && (status.ready.Reason == lodiav1alpha1.ReasonPreparing || status.ready.Reason == lodiav1alpha1.ReasonPrepared) {
				status = waiting(lodiav1alpha1.ReasonCompleting, "another rotation of "+s.what+" has started before every API server had restarted for this one, and this object is Completed together with that", o)
			}
		case q.unenforced[o.UID] != "":
			mark, status = true, waiting(lodiav1alpha1.ReasonPolicyNotEnforced, "Lodia cannot tell whether the admission policy "+lodiav1alpha1.CredentialRotationPolicy+" checked this object: "+q.unenforced[o.UID]+"; nothing is rotated for it, create another object once the policy is in place", o)
		case marked(o) && copied != string(o.UID):
			// Mostly the copy of a finished rotation, as a restore of the management cluster makes it.
			status = waiting(lodiav1alpha1.ReasonRecordLost, "this object is a copy of one that Lodia has acted on already (UID "+copied+"), so it rotates nothing: create another only if the credential still has to be rotated", o)
		case marked(o):
			status = waiting(lodiav1alpha1.ReasonRecordLost, "Lodia has already acted on this object, and no Secret records its rotation any more, so it rotates nothing more: create another if the credential still has to be rotated", o)
		default:
			reason, message := s.stalled(o)
			if reason == "" {
				continue
			}
			status = waiting(reason, message, o)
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

// turn is what an object says that waits for the end of the rotation under way.
func (q *queue) turn(cp *lodiav1alpha1.ControlPlane, rec record, what string) string {
	message := "a rotation of " + what + " is under way, which no CredentialRotation asks for any more"
	if i := slices.IndexFunc(q.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return slices.Contains(rec.uids, o.UID) && !final(&o, cp)
	}); i >= 0 {
		message = "CredentialRotation " + q.objects[i].Name + " is rotating " + what
	}
	if len(rec.replaced) > 0 && rec.grace != nil && !rec.since.IsZero() {
		message += ", with a grace until " + rfc3339(rec.graceEnd())
	}
	return message + "; the rotation for this object starts by itself after that"
}

// unattended says whether the rotation under way has no object that is left.
func (q *queue) unattended(cp *lodiav1alpha1.ControlPlane, rec record) bool {
	return len(rec.replaced) > 0 && len(rec.uids) > 0 && !slices.ContainsFunc(q.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return slices.Contains(rec.uids, o.UID) && !final(&o, cp)
	})
}

func rfc3339(at time.Time) string {
	return at.UTC().Format(time.RFC3339)
}

const (
	lostKeys  = "https://docs.lodia.io/runbooks/ca-key/"
	joinAgain = "https://docs.lodia.io/guides/rotate-credentials/#when-the-nodes-have-to-join-again"
	// A refused kubelet shows the old certificate until that expires, and then needs the bootstrap kubeconfig, which kubeadm join has deleted.
	// Only one that has not restarted since its join, and whose token is still valid, may get a new one by itself.
	cutOff = "every node that still has an old certificate is cut off until it joins again"
	// While most nodes are cut off, Lodia holds the controller manager, which signs the certificates of those that join.
	holdFirst = ": first set spec.health.holdControllerManager to false, then see " + joinAgain
)

// tenantFollows says whether the tenant has lost the trust that the bundle has lost, which Tenant reports
// (docs/decisions/trust-ends-with-a-restart.md).
func (t *tenant) tenantFollows(bundle *corev1.Secret) bool {
	addons := t.cp.Status.Addons
	return addons != nil && addons.TrustTime != nil && addons.TrustTime.Time.Equal(contract.RestartTime(bundle.Annotations))
}

// rotationEnd cannot say which of its two steps is left: PKI reads Tenant's report alone, which comes after both.
func (t *tenant) rotationEnd() string {
	return "the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more; if that takes long, the conditions of ControlPlane " + t.cp.Name + " say why"
}

func (r *Part) applyRotation(ctx context.Context, o *lodiav1alpha1.CredentialRotation, status rotationStatus) error {
	c := status.ready
	c.Type, c.ObservedGeneration, c.LastTransitionTime = lodiav1alpha1.ConditionReady, o.Generation, metav1.NewTime(r.Clock.Now())
	w := statuswrite.Writer{Client: r.Client, Manager: contract.BuilderFieldManager, Events: r.Events}
	ctx = logf.IntoContext(ctx, logf.FromContext(ctx).WithValues("credentialRotation", client.ObjectKeyFromObject(o)))
	if _, err := statuswrite.Write(ctx, w, o, func(next *lodiav1alpha1.CredentialRotation) {
		next.Status.StartTime, next.Status.DistrustTime, next.Status.CompletionTime = status.start, status.distrust, status.completion
		meta.SetStatusCondition(&next.Status.Conditions, c)
	}); err != nil {
		return fmt.Errorf("write the status of CredentialRotation %s: %w", o.Name, err)
	}
	return nil
}

// waitRotations is for a pass that does not act on the rotations.
func (r *Part) waitRotations(ctx context.Context, cp *lodiav1alpha1.ControlPlane, objects []lodiav1alpha1.CredentialRotation, reason, message string) error {
	var errs []error
	for i := range objects {
		// One that waits for its turn goes on saying so, for that tells that it was not made for what is lost since.
		if o := &objects[i]; !final(o, cp) && (reason == lodiav1alpha1.ReasonControlPlaneNotFound || !says(o, lodiav1alpha1.ReasonRotationInProgress)) {
			errs = append(errs, r.applyRotation(ctx, o, waiting(reason, message, o)))
		}
	}
	return errors.Join(errs...)
}

// Untold are the rotations of a ControlPlane that the cache lacks, but for those that have been told so.
func (r *Part) Untold(ctx context.Context, key client.ObjectKey) ([]lodiav1alpha1.CredentialRotation, error) {
	objects, err := rotationsIn(ctx, r.Client, key.Namespace, key.Name)
	return slices.DeleteFunc(objects, func(o lodiav1alpha1.CredentialRotation) bool {
		ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
		return final(&o, nil) || ready != nil && ready.Reason == lodiav1alpha1.ReasonControlPlaneNotFound
	}), err
}

// Tell is only for a ControlPlane that the API server lacks, too: the reason freezes an object's spec until PKI writes another.
func (r *Part) Tell(ctx context.Context, key client.ObjectKey, untold []lodiav1alpha1.CredentialRotation) error {
	return r.waitRotations(ctx, nil, untold, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+key.Name+" in this namespace")
}

func (t *tenant) rotationNote() string {
	note := ""
	if left := t.clientRecord(); t.clientQueue.unattended(t.cp, left) {
		note = "; a rotation of the client CA that no CredentialRotation drives runs to its end"
		if left.revoke {
			note += ", and then " + cutOff + holdFirst
		}
	}
	if t.unattended(&t.requestRotation) {
		note += "; a rotation of the request CA that no CredentialRotation drives runs to its end"
	}
	return note
}
