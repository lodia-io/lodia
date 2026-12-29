// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
)

// final says whether o drives no rotation any more: it is Completed, not checked by the admission policy, or older than its ControlPlane.
// RecordLost is not final, since the Secret may come back.
// The creation times tell an older one, also where its status is lost, and PKI still writes ControlPlaneNotFound to it.
func final(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return c != nil && (c.Status == metav1.ConditionTrue || c.Reason == lodiav1alpha1.ReasonPolicyNotEnforced) || predates(o, cp)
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

// bundleStored is asked before a rotation starts and before the old client CA leaves: the bundle is the one record of what the API servers trust
// (docs/decisions/lost-keys-are-put-back.md).
func (t *tenant) bundleStored() bool {
	return isStored(t.existing[t.secret(lodiav1alpha1.ClientCASecret)])
}

func isStored(bundle *corev1.Secret) bool {
	trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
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

type rotationStatus struct {
	ready                metav1.Condition
	graceEnd, completion *metav1.Time
}

func waiting(reason, message string) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: message}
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

// absentGrace is what gracePeriodSeconds counts as where an object that may have one names none.
// Of the cluster CA it is clusterGrace.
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
	// named are those of the record that are not Completed yet.
	named []types.UID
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
		q.named = append(q.named, o.UID)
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
	// The grace of a lost cluster CA is for nodes that are not replaced yet, so the object under way names it as long as it is there.
	if waiting[0].Spec.Credential != lodiav1alpha1.RotationCredentialClusterCA || len(named) == 0 && *q.wish.grace == 0 {
		q.lowest = shorter(q.lowest, q.wish.grace)
	}
	q.wish.uids = append(q.wish.uids, q.named...)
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
	case o.Spec.GracePeriodSeconds == nil && o.Spec.Credential == lodiav1alpha1.RotationCredentialClusterCA:
		return new(clusterGrace)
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
	waits   func() rotationStatus
	stalled func(o *lodiav1alpha1.CredentialRotation) (reason, message string)
}

func (r *Part) reportQueue(ctx context.Context, t *tenant, q *queue, s standing) error {
	var errs []error
	for i := range q.objects {
		o := &q.objects[i]
		status, mark := q.verdict(t.cp, s, o)
		if status == nil {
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
		errs = append(errs, r.applyRotation(ctx, o, *status))
	}
	return errors.Join(errs...)
}

// verdict is what o says from now on, and nil where that stays.
// mark says that Lodia has acted on it, or refuses to, so that it asks for nothing again.
func (q *queue) verdict(cp *lodiav1alpha1.ControlPlane, s standing, o *lodiav1alpha1.CredentialRotation) (status *rotationStatus, mark bool) {
	answer := func(reason, message string) *rotationStatus { return &rotationStatus{ready: waiting(reason, message)} }
	switch copied := o.Annotations[lodiav1alpha1.DecidedUIDAnnotation]; {
	case final(o, nil), predates(o, cp) && marked(o) && says(o, lodiav1alpha1.ReasonControlPlaneNotFound):
		return nil, false
	case predates(o, cp):
		return answer(lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+cp.Name+" was created at "+rfc3339(cp.CreationTimestamp.Time)+", after this object, so this object rotates nothing: create another if a credential of this ControlPlane has to be rotated"), true
	case slices.Contains(s.left.uids, o.UID):
		waits := s.waits()
		if reason := waits.ready.Reason; says(o, lodiav1alpha1.ReasonCompleting) && (reason == lodiav1alpha1.ReasonPreparing || reason == lodiav1alpha1.ReasonPrepared) {
			waits.ready = waiting(lodiav1alpha1.ReasonCompleting, "another rotation of "+s.what+" has started before every API server had restarted for this one, and this object is Completed together with that")
		}
		return &waits, true
	case q.unenforced[o.UID] != "":
		return answer(lodiav1alpha1.ReasonPolicyNotEnforced, "Lodia cannot tell whether the admission policy "+lodiav1alpha1.CredentialRotationPolicy+" checked this object: "+q.unenforced[o.UID]+"; nothing is rotated for it, create another object once the policy is in place"), true
	case marked(o) && copied != string(o.UID):
		// Mostly the copy of a finished rotation, as a restore of the management cluster makes it.
		return answer(lodiav1alpha1.ReasonRecordLost, "this object is a copy of one that Lodia has acted on already (UID "+copied+"), so it rotates nothing: create another only if the credential still has to be rotated"), false
	case marked(o):
		return answer(lodiav1alpha1.ReasonRecordLost, "Lodia has already acted on this object, and no Secret records its rotation any more, so it rotates nothing more: create another if the credential still has to be rotated"), false
	}
	reason, message := s.stalled(o)
	if reason == "" {
		return nil, false
	}
	return answer(reason, message), false
}

// turn is what an object says that waits for the end of the rotation under way.
func (q *queue) turn(cp *lodiav1alpha1.ControlPlane, rec record, what string) string {
	message := "a rotation of " + what + " is under way, which no CredentialRotation asks for"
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

func (t *tenant) lostRecord(ca, what string) string {
	return "Secret " + t.name("cakey-"+ca) + " is lost: put its newest copy back, or create another CredentialRotation, which replaces " + what + " without it"
}

func (t *tenant) certificatesSay() string {
	return "CertificatesReady of ControlPlane " + t.cp.Name + " says what is missing"
}

func rfc3339(at time.Time) string {
	return at.UTC().Format(time.RFC3339)
}

const (
	lostKeys       = "https://docs.lodia.io/runbooks/ca-key/"
	lostClusterCA  = lostKeys + "#cakey-cluster"
	afterClusterCA = "https://docs.lodia.io/guides/rotate-cluster-ca/#after-the-rotation"
	joinAgain      = "https://docs.lodia.io/guides/rotate-credentials/#when-the-nodes-have-to-join-again"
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
	return addons != nil && follows(addons.TrustTime, bundle)
}

func follows(reported *metav1.Time, bundle *corev1.Secret) bool {
	return reported != nil && bundle != nil && reported.Time.Equal(contract.RestartTime(bundle.Annotations))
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
		next.Status.GraceEndTime, next.Status.CompletionTime = status.graceEnd, status.completion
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
			errs = append(errs, r.applyRotation(ctx, o, rotationStatus{ready: waiting(reason, message), graceEnd: o.Status.GraceEndTime}))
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
	note := t.clusterNote()
	if left := t.clientRecord(); t.clientQueue.unattended(t.cp, left) {
		note += "; a rotation of the client CA that no CredentialRotation drives runs to its end"
		if left.revoke {
			note += ", and then " + cutOff + holdFirst
		}
	}
	if t.requestQueue.unattended(t.cp, t.requestRecord()) {
		note += "; a rotation of the request CA that no CredentialRotation drives runs to its end"
	}
	return note
}
