// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// The bundle is the one record of what the API servers trust (docs/decisions/lost-keys-are-put-back.md).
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
// Of the cluster CA it is clusterGrace, and of the kubelet signer signerGrace.
const absentGrace = int64((certs.KubeconfigRequestLifetime + time.Hour) / time.Second)

// queue are the objects of one credential, of which those that its record does not name yet wait for their turn
// (docs/decisions/rotations-run-from-secrets.md).
type queue struct {
	objects []lodiav1alpha1.CredentialRotation
	// unenforced says, by UID, why the admission policy may not have checked an object that waits.
	unenforced map[types.UID]string
	// wish is what those that wait ask for, and nil while none does.
	wish *wish
	// lowest is the shortest grace that one of them names for the rotation under way, or that one of the open ones has.
	lowest *int64
	// open says that one of those that the record names is neither Completed nor refused, so that no other rotation begins.
	open bool
	// replace says that one of those that wait, or of the open ones, has ifLost Replace.
	replace bool
}

func (r *Part) readQueue(ctx context.Context, t *tenant, rec record, credential lodiav1alpha1.RotationCredential, objects []lodiav1alpha1.CredentialRotation) (queue, error) {
	q := queue{objects: of(objects, credential), unenforced: map[types.UID]string{}}
	waits := func(o lodiav1alpha1.CredentialRotation) bool {
		return !final(&o, t.cp) && !marked(&o) && !rec.names(o)
	}
	if slices.ContainsFunc(q.objects, waits) {
		// Listed live, since a rotation that has started cannot be undone.
		live, err := rotationsIn(ctx, r.Reader, t.cp.Namespace, t.cp.Name)
		if err != nil {
			return q, err
		}
		q.objects = of(live, credential)
	}
	var waiting []*lodiav1alpha1.CredentialRotation
	for i := range q.objects {
		o := &q.objects[i]
		grace := o.Spec.GracePeriodSeconds
		switch {
		case waits(*o):
			if !checked(o) {
				why, err := unenforced(ctx, r.Reader, lodiav1alpha1.CredentialRotationPolicy, "the object", o.CreationTimestamp.Time, r.PolicyGrace)
				if err != nil {
					return q, err
				}
				if why != "" {
					q.unenforced[o.UID] = why
					continue
				}
			}
			if credential == lodiav1alpha1.RotationCredentialClusterCA {
				// A lost CA is replaced for those with ifLost Replace alone, and the next rotation, with the key of the new one, serves the others.
				if rec.own != nil || t.replaces(o) {
					waiting = append(waiting, o)
				}
				continue
			}
			waiting = append(waiting, o)
			if credential == lodiav1alpha1.RotationCredentialKubeletSigner && *graceOf(o) > 0 {
				// The nodes join again once the object that they do it for is Prepared, and this one is not.
				grace = nil
			}
		case !final(o, t.cp) && rec.names(*o):
			q.open, grace = true, graceOf(o)
		default:
			continue
		}
		q.lowest = shorter(q.lowest, grace)
		q.replace = q.replace || t.replaces(o)
	}
	q.wish = t.ask(waiting)
	// The grace of a lost cluster CA is for nodes that are not replaced yet, so the object under way names it as long as it is there.
	// Once that is gone a 0 does.
	if credential == lodiav1alpha1.RotationCredentialClusterCA && !q.open && slices.ContainsFunc(waiting, func(o *lodiav1alpha1.CredentialRotation) bool { return *graceOf(o) == 0 }) {
		q.lowest = new(int64(0))
	}
	return q, nil
}

// ask has one first write serve every object that waits, with the shortest grace among them.
func (t *tenant) ask(waiting []*lodiav1alpha1.CredentialRotation) *wish {
	if len(waiting) == 0 {
		return nil
	}
	w := &wish{}
	for _, o := range waiting {
		w.uids = append(w.uids, o.UID)
		w.grace = shorter(w.grace, graceOf(o))
		w.replace = w.replace || t.replaces(o)
	}
	return w
}

// replaces says whether what is lost is replaced for o. Before the first Etcd nobody has been told of a credential, so nothing is lost with it.
func (t *tenant) replaces(o *lodiav1alpha1.CredentialRotation) bool {
	return t.seen.NoEtcdYet || o.Spec.IfLost == lodiav1alpha1.IfLostReplace
}

func says(o *lodiav1alpha1.CredentialRotation, reason string) bool {
	ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return ready != nil && ready.Reason == reason
}

// checked says that o has been told its turn, which it is only once the admission policy is in place, and that its spec is as it was then.
func checked(o *lodiav1alpha1.CredentialRotation) bool {
	ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return ready != nil && ready.Reason == lodiav1alpha1.ReasonRotationInProgress && ready.ObservedGeneration == o.Generation
}

// graceOf is nil where nothing waits for a grace.
func graceOf(o *lodiav1alpha1.CredentialRotation) *int64 {
	switch {
	case o.Spec.Credential == lodiav1alpha1.RotationCredentialInternalCAs, o.Spec.Credential == lodiav1alpha1.RotationCredentialClientCA:
		return nil
	case o.Spec.GracePeriodSeconds == nil && o.Spec.Credential == lodiav1alpha1.RotationCredentialClusterCA:
		return new(clusterGrace)
	case o.Spec.GracePeriodSeconds == nil && o.Spec.Credential == lodiav1alpha1.RotationCredentialKubeletSigner:
		return new(signerGrace)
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
	left record
	// waits is what an object that the record names waits for, and stalled why one that it does not name has not started, empty where the next run starts it.
	waits   func() rotationStatus
	stalled func(o *lodiav1alpha1.CredentialRotation) (reason, message string)
	// irreplaceable is what an object says whose record is lost, where no other object replaces that.
	irreplaceable string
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
	case final(o, nil):
		return nil, false
	case predates(o, cp):
		return answer(lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+cp.Name+" was created at "+rfc3339(cp.CreationTimestamp.Time)+", after this object, so this object rotates nothing: create another if a credential of this ControlPlane has to be rotated"), true
	case s.left.names(*o):
		waits := s.waits()
		return &waits, true
	case q.unenforced[o.UID] != "":
		return answer(lodiav1alpha1.ReasonPolicyNotEnforced, "Lodia cannot tell whether the admission policy "+lodiav1alpha1.CredentialRotationPolicy+" checked this object: "+q.unenforced[o.UID]+"; nothing is rotated for it, create another object once the policy is in place"), true
	case marked(o) && copied != string(o.UID):
		// Mostly the copy of a finished rotation, as a restore of the management cluster makes it.
		return answer(lodiav1alpha1.ReasonRecordLost, "this object is a copy of one that Lodia has acted on already (UID "+copied+"), so it rotates nothing: create another only if the credential still has to be rotated"), false
	case marked(o) && s.irreplaceable != "":
		return answer(lodiav1alpha1.ReasonWaitingForCertificates, s.irreplaceable), false
	case marked(o):
		return answer(lodiav1alpha1.ReasonRecordLost, "Lodia has already acted on this object or refused it, and no Secret records a rotation for it, so it rotates nothing more: create another if the credential still has to be rotated"), false
	}
	reason, message := s.stalled(o)
	if reason == "" {
		return nil, false
	}
	return answer(reason, message), false
}

// turn is what an object says that waits for the end of the rotation under way.
func (q *queue) turn(rec record, what string) string {
	message := "a rotation of " + what + " is under way, which no CredentialRotation asks for"
	if i := slices.IndexFunc(q.objects, rec.names); i >= 0 {
		message = "CredentialRotation " + q.objects[i].Name + " is rotating " + what
	}
	if !rec.since.IsZero() {
		message += ", with a grace until " + rfc3339(rec.graceEnd())
	}
	return message + "; the rotation for this object starts by itself after that"
}

// unattended says whether the rotation under way has no object that is left.
func (q *queue) unattended(rec record) bool {
	return len(rec.replaced) > 0 && q.left(rec)
}

// left says whether the objects that rec names are all gone.
func (q *queue) left(rec record) bool {
	return len(rec.uids) > 0 && !slices.ContainsFunc(q.objects, rec.names)
}

// lostSay is what an object without ifLost Replace says that waits for the Secret name.
func lostSay(name, cost string) (reason, message string) {
	return lodiav1alpha1.ReasonWaitingForCertificates, "Secret " + name + " is lost: put its newest copy back, or set ifLost to Replace" + cost + ", see " + lostKeys
}

func (t *tenant) bareSay() string {
	return "Secret " + t.secret(lodiav1alpha1.ClientCASecret) + " is gone, and no other says which kubelet signer the nodes have: put it back, see " + lostKeys + ", or have a CredentialRotation of the kubelet signer with ifLost Replace and gracePeriodSeconds 0, which cuts every node off at once"
}

func (t *tenant) certificatesSay() string {
	return "CertificatesReady of ControlPlane " + t.cp.Name + " says what is missing"
}

func rfc3339(at time.Time) string {
	return at.UTC().Format(time.RFC3339)
}

const (
	lostKeys       = "https://docs.lodia.io/runbooks/ca-key/"
	lostClusterCA  = "https://docs.lodia.io/guides/rotate-cluster-ca/#when-the-key-is-lost"
	afterClusterCA = "https://docs.lodia.io/guides/rotate-cluster-ca/#after-the-rotation"
	joinAgain      = "https://docs.lodia.io/guides/rotate-credentials/#when-the-nodes-have-to-join-again"

	internalCAsGuide = "https://docs.lodia.io/guides/rotate-internal-cas/"

	// A refused kubelet shows the old certificate until that expires, and then needs the bootstrap kubeconfig, which kubeadm join has deleted.
	// Only one that has not restarted since its join, and whose token is still valid, may get a new one by itself.
	cutOff = "every node that still has an old certificate is cut off until it joins again"
	// internalCost is of an internal CA that is lost, alone or with what it has signed.
	internalCost = ", which can interrupt etcd, the tunnel and extension API servers"
	// While most nodes are cut off, Lodia holds the controller manager, which signs the certificates of those that join.
	holdFirst = ": first set spec.health.holdControllerManager to false, then see " + joinAgain
)

// tenantFollows says whether the tenant's own copy of the bundle holds what the bundle holds, which Tenant reports
// (docs/decisions/trust-ends-with-a-restart.md).
// Tenant reports the later time of two bundles, and each new one is later than all before it.
func (t *tenant) tenantFollows(bundle *corev1.Secret) bool {
	addons := t.cp.Status.Addons
	return addons != nil && addons.TrustTime != nil && bundle != nil && !addons.TrustTime.Time.Before(contract.RestartTime(bundle.Annotations))
}

// rotationEnd cannot say which of its two steps is left: PKI reads Tenant's report alone, which comes after both.
func (t *tenant) rotationEnd() string {
	return "the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more" + t.says()
}

func (t *tenant) says() string {
	return "; if that takes long, the conditions of ControlPlane " + t.cp.Name + " say why"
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
		// One that says RecordLost rotates nothing after the pause either.
		if o := &objects[i]; !final(o, cp) && (reason == lodiav1alpha1.ReasonControlPlaneNotFound || !says(o, lodiav1alpha1.ReasonRecordLost)) {
			errs = append(errs, r.applyRotation(ctx, o, rotationStatus{ready: waiting(reason, message), graceEnd: o.Status.GraceEndTime}))
		}
	}
	return errors.Join(errs...)
}

// Untold are the rotations of a ControlPlane that the cache lacks, but for those that have been told so.
func (r *Part) Untold(ctx context.Context, key client.ObjectKey) ([]lodiav1alpha1.CredentialRotation, error) {
	objects, err := rotationsIn(ctx, r.Client, key.Namespace, key.Name)
	return slices.DeleteFunc(objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return final(&o, nil) || says(&o, lodiav1alpha1.ReasonControlPlaneNotFound)
	}), err
}

// Tell is only for a ControlPlane that the API server lacks, too: the reason freezes an object's spec until PKI writes another.
func (r *Part) Tell(ctx context.Context, key client.ObjectKey, untold []lodiav1alpha1.CredentialRotation) error {
	return r.waitRotations(ctx, nil, untold, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+key.Name+" in this namespace")
}

func (t *tenant) rotationNote() string {
	note := t.clusterNote()
	if slices.ContainsFunc(slices.Collect(maps.Values(t.internal)), t.internalQueue.unattended) {
		note += "; a rotation of the internal CAs that no CredentialRotation drives runs to its end"
	}
	if t.clientQueue.unattended(t.clientRecord()) {
		note += "; a rotation of the client CA that no CredentialRotation drives runs to its end"
	}
	if left := t.signerRecord(); t.signerQueue.unattended(left.record) || left.waits() && t.signerQueue.left(left.record) {
		note += "; a rotation of the kubelet signer that no CredentialRotation drives runs to its end"
		if left.cuts() {
			if t.now.Before(left.graceEnd()) {
				note += ", at " + rfc3339(left.graceEnd())
			}
			note += ", and then " + cutOff + holdFirst
		}
	}
	if t.requestQueue.unattended(t.requestRecord()) {
		note += "; a rotation of the request CA that no CredentialRotation drives runs to its end"
	}
	if left := readKeys(t.existing[t.secret(lodiav1alpha1.ServiceAccountKeysSecret)]); left.rotating() && !slices.ContainsFunc(t.keyQueue.objects, left.names) {
		note += "; a rotation of the ServiceAccount key that no CredentialRotation drives runs to its end"
	}
	return note + t.encryptionNote()
}
