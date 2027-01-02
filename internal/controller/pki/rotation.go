// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
)

// final says whether o drives no rotation any more: it is Completed, not checked by the admission policy, or older than its ControlPlane.
// The creation times tell an older one, also where its status is lost, and PKI still writes ControlPlaneNotFound to it.
func final(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady)
	return c != nil && (c.Status == metav1.ConditionTrue || c.Reason == lodiav1alpha1.ReasonPolicyNotEnforced) || predates(o, cp)
}

// predates says whether o asked about an earlier ControlPlane of the name.
func predates(o *lodiav1alpha1.CredentialRotation, cp *lodiav1alpha1.ControlPlane) bool {
	return cp != nil && o.CreationTimestamp.Before(&cp.CreationTimestamp)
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

// absentGrace is what gracePeriodSeconds counts as where it is left out of a rotation of the request CA or of a key.
const absentGrace = int64((certs.KubeconfigRequestLifetime + time.Hour) / time.Second)

// rotatable is a credential that a CredentialRotation replaces
// (docs/decisions/rotations-run-from-secrets.md).
type rotatable struct {
	name lodiav1alpha1.RotationCredential
	// secret has its record.
	secret lodiav1alpha1.Secret
	// what is its name in a message.
	what string
	// absent is what gracePeriodSeconds counts as where it is left out, and 0 where nothing waits for a grace.
	absent int64
	// stands reads its record as it counts, and nothing where that is lost or an old copy lies in its place.
	// busy says that a rotation is under way, whoever asked for it.
	stands func(*tenant) (left record, busy bool)
	// waits is what an object says that the record names.
	waits func(*Part, *tenant) (reason, message string)
}

var rotatables = []rotatable{
	{
		name: lodiav1alpha1.RotationCredentialClusterCA, secret: "cakey-" + clusterCA, what: "the cluster CA", absent: clusterGrace,
		stands: rotating((*tenant).clusterRecord), waits: (*Part).clusterWaits,
	},
	{
		name: lodiav1alpha1.RotationCredentialKubeletSigner, secret: lodiav1alpha1.KubeletSignerSecret, what: "the kubelet signer", absent: signerGrace,
		stands: (*tenant).signerStands, waits: (*Part).signerWaits,
	},
	{
		name: lodiav1alpha1.RotationCredentialClientCA, secret: contract.ClientCAKeySecret, what: "the client CA",
		stands: rotating((*tenant).clientRecord), waits: (*Part).clientWaits,
	},
	{
		name: etcd.credential, secret: "cakey-" + etcdCA, what: "the etcd CA",
		stands: rotating(etcd.record), waits: etcd.waits,
	},
	{
		name: frontProxy.credential, secret: "cakey-" + frontProxyCA, what: "the front-proxy CA",
		stands: rotating(frontProxy.record), waits: frontProxy.waits,
	},
	{
		name: lodiav1alpha1.RotationCredentialKubeconfigRequestCA, secret: "cakey-" + requestCA, what: "the request CA", absent: absentGrace,
		stands: rotating((*tenant).requestRecord), waits: (*Part).requestWaits,
	},
	{
		name: lodiav1alpha1.RotationCredentialServiceAccountKey, secret: lodiav1alpha1.ServiceAccountKeysSecret, what: "the ServiceAccount key", absent: absentGrace,
		stands: (*tenant).keyStands, waits: (*Part).keyWaits,
	},
	{
		name: lodiav1alpha1.RotationCredentialEncryptionKey, secret: lodiav1alpha1.EncryptionConfigSecret, what: "the encryption key", absent: absentGrace,
		stands: (*tenant).encryptionStands, waits: (*Part).encryptionWaits,
	},
}

func rotating(read func(*tenant) record) func(*tenant) (record, bool) {
	return func(t *tenant) (record, bool) {
		left := read(t)
		return left, len(left.replaced) > 0
	}
}

// The bundle is the one record of what the API servers trust (docs/decisions/lost-keys-are-put-back.md).
func (t *tenant) bundleStored() bool {
	return len(roots(t.existing[t.secret(lodiav1alpha1.ClientCASecret)])) > 0
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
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

// queue are the objects of one credential, of which those that its record does not name yet wait for their turn.
type queue struct {
	objects []lodiav1alpha1.CredentialRotation
	// unenforced says, by UID, why the admission policy may not have checked an object that waits.
	unenforced map[types.UID]string
	// wish is what those that wait ask for, and nil while none does.
	wish *wish
	// lowest is the shortest grace that one of them names for the rotation under way, or that one of the open ones has.
	lowest *int64
	// own is that of the open ones alone.
	own *int64
	// open is one that the record names and that is neither Completed nor refused, so that no other rotation begins, and empty without one.
	open string
}

func (r *Part) readQueue(ctx context.Context, t *tenant, c rotatable, objects []lodiav1alpha1.CredentialRotation) (queue, error) {
	rec, _ := c.stands(t)
	ofAnother := func(o lodiav1alpha1.CredentialRotation) bool { return o.Spec.Credential != c.name }
	waits := func(o lodiav1alpha1.CredentialRotation) bool { return !final(&o, t.cp) && !rec.names(o) }
	q := queue{objects: slices.DeleteFunc(slices.Clone(objects), ofAnother), unenforced: map[types.UID]string{}}
	if slices.ContainsFunc(q.objects, waits) {
		// Listed live, since a rotation that has started cannot be undone.
		live, err := rotationsIn(ctx, r.Reader, t.cp.Namespace, t.cp.Name)
		if err != nil {
			return q, err
		}
		q.objects = slices.DeleteFunc(live, ofAnother)
	}
	for i := range q.objects {
		o := &q.objects[i]
		named, grace := o.Spec.GracePeriodSeconds, c.grace(o)
		switch {
		case waits(*o):
			if checkedAt(o) != o.Generation {
				why, err := unenforced(ctx, r.Reader, lodiav1alpha1.CredentialRotationPolicy, "the object", o.CreationTimestamp.Time, r.PolicyGrace)
				if err != nil {
					return q, err
				}
				if why != "" {
					q.unenforced[o.UID] = why
					continue
				}
			}
			// One first write serves every object that waits, with the shortest grace among them.
			if q.wish == nil {
				q.wish = &wish{}
			}
			q.wish.uids, q.wish.grace = append(q.wish.uids, o.UID), shorter(q.wish.grace, grace)
			q.wish.replace = q.wish.replace || o.Spec.IfLost == lodiav1alpha1.IfLostReplace && !spent(o)
			if c.name == lodiav1alpha1.RotationCredentialKubeletSigner && *grace > 0 {
				// The nodes join again once the object that they do it for is Prepared, and this one is not.
				continue
			}
		case !final(o, t.cp) && rec.names(*o):
			q.open, named, q.own = o.Name, grace, shorter(q.own, grace)
		default:
			continue
		}
		q.lowest = shorter(q.lowest, named)
	}
	// The first one is for nobody, and an object from before it gets another once the control plane runs, so that there is an old one to speak of.
	// Only of the cluster CA that is sooner, since an empty etcd waits for another (docs/decisions/etcd-data-belongs-to-a-uid.md).
	switch first := t.existing[t.secret(c.secret)] == nil; {
	case !t.seen.NoEtcdYet:
	case first:
		q.wish = &wish{replace: true}
	case c.name != lodiav1alpha1.RotationCredentialClusterCA:
		q.wish = nil
	}
	return q, nil
}

// spent says that the grace of o is dated, or was before its Secret was lost again.
// Once it begins there is a copy to ask for (docs/operate/ca-keys.md), and ifLost of o was for the loss before it.
func spent(o *lodiav1alpha1.CredentialRotation) bool {
	return o.Spec.IfLost == lodiav1alpha1.IfLostReplace && o.Status.GraceEndTime != nil
}

// checkedAt is the generation of o that a run with the admission policy in place has answered, and 0 without one.
func checkedAt(o *lodiav1alpha1.CredentialRotation) int64 {
	if ready := meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
		return ready.ObservedGeneration
	}
	return 0
}

// grace is nil where nothing waits for one.
func (c rotatable) grace(o *lodiav1alpha1.CredentialRotation) *int64 {
	switch {
	case c.absent == 0:
		return nil
	case o.Spec.GracePeriodSeconds == nil:
		return new(c.absent)
	}
	return o.Spec.GracePeriodSeconds
}

func shorter(a, b *int64) *int64 {
	if a == nil || b != nil && *b < *a {
		return b
	}
	return a
}

// reportQueue goes by the Secrets as the run leaves them: what a failed write would have changed does not count.
func (r *Part) reportQueue(ctx context.Context, t *tenant, c rotatable) error {
	var errs []error
	for i := range t.queues[c.name].objects {
		o := &t.queues[c.name].objects[i]
		if status := r.verdict(t, c, o); status != nil {
			status.ready.ObservedGeneration = o.Generation
			errs = append(errs, r.applyRotation(ctx, o, *status))
		}
	}
	return errors.Join(errs...)
}

// verdict is what o says from now on, and nil where that stays.
func (r *Part) verdict(t *tenant, c rotatable, o *lodiav1alpha1.CredentialRotation) *rotationStatus {
	var graceEnd *metav1.Time
	if spent(o) {
		graceEnd = o.Status.GraceEndTime
	}
	answer := func(reason, message string) *rotationStatus {
		return &rotationStatus{ready: waiting(reason, message), graceEnd: graceEnd}
	}
	q := t.queues[c.name]
	left, busy := c.stands(t)
	switch {
	case final(o, nil):
		return nil
	case predates(o, t.cp):
		return answer(lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+t.cp.Name+" was created at "+rfc3339(t.cp.CreationTimestamp.Time)+", after this object, so this object rotates nothing: create another if a credential of this ControlPlane has to be rotated")
	case q.unenforced[o.UID] != "":
		return answer(lodiav1alpha1.ReasonPolicyNotEnforced, "Lodia cannot tell whether the admission policy "+lodiav1alpha1.CredentialRotationPolicy+" checked this object: "+q.unenforced[o.UID]+"; nothing is rotated for it, create another object once the policy is in place")
	case t.lost[c.name] != "":
		say := t.lost[c.name]
		if spent(o) {
			say += "; ifLost of this object counted until its grace began: create another object if no copy will come"
		}
		return answer(lodiav1alpha1.ReasonWaitingForCertificates, say)
	case left.names(*o):
		status := answer(c.waits(r, t))
		status.graceEnd = nil
		if !left.since.IsZero() {
			end := left.graceEnd()
			if c.name == lodiav1alpha1.RotationCredentialClusterCA {
				end, _ = t.clusterCut(left)
			}
			status.graceEnd = &metav1.Time{Time: end}
		}
		if status.ready.Reason == lodiav1alpha1.ReasonCompleted {
			status.ready.Status, status.completion = metav1.ConditionTrue, &metav1.Time{Time: t.now.UTC()}
		}
		return status
	case q.open != "":
		return answer(lodiav1alpha1.ReasonRotationInProgress, "CredentialRotation "+q.open+" is rotating "+c.what+t.until(left)+"; the rotation for this object starts by itself after that")
	case busy:
		return answer(lodiav1alpha1.ReasonRotationInProgress, "a rotation of "+c.what+" that no CredentialRotation drives is under way"+t.until(left)+"; the rotation for this object starts by itself, at the latest after that")
	case t.certificatesReady().Status == metav1.ConditionTrue, t.seen.NoEtcdYet && t.existing[t.secret(c.secret)] != nil:
		return answer(lodiav1alpha1.ReasonWaitingForCertificates, "the rotation for this object starts by itself, at the latest once the control plane runs with "+c.what+" that is there now")
	}
	return answer(lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay())
}

func (t *tenant) until(left record) string {
	if left.since.IsZero() || !t.now.Before(left.graceEnd()) {
		return ""
	}
	return ", with a grace until " + rfc3339(left.graceEnd())
}

// lose has CertificatesReady, and each object that waits for it, say what a person can do about a lost credential.
func (t *tenant) lose(name lodiav1alpha1.RotationCredential, secret lodiav1alpha1.Secret, cost string) {
	t.lost[name] = "Secret " + t.secret(secret) + " is lost or cannot be read: put its newest copy back, or have a CredentialRotation of " + string(name) + " with ifLost Replace, which " + cost + ", see " + lostKeys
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
	joinAgain      = "https://docs.lodia.io/guides/rotate-kubelet-signer/#when-the-nodes-have-to-join-again"

	frontProxyGuide = "https://docs.lodia.io/guides/rotate-front-proxy-ca/"

	// A refused kubelet shows the old certificate until that expires, and then needs the bootstrap kubeconfig, which kubeadm join has deleted.
	// Only one that has not restarted since its join, and whose token is still valid, may get a new one by itself.
	cutOff = "every node that still has an old certificate is cut off until it joins again"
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
	c.Type, c.LastTransitionTime = lodiav1alpha1.ConditionReady, metav1.NewTime(r.Clock.Now())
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

// waitRotations is for a pass that does not act on the rotations, so that none counts as checked for it.
func (r *Part) waitRotations(ctx context.Context, cp *lodiav1alpha1.ControlPlane, objects []lodiav1alpha1.CredentialRotation, reason, message string) error {
	var errs []error
	for i := range objects {
		if o := &objects[i]; !final(o, cp) {
			ready := waiting(reason, message)
			ready.ObservedGeneration = checkedAt(o)
			errs = append(errs, r.applyRotation(ctx, o, rotationStatus{ready: ready, graceEnd: o.Status.GraceEndTime}))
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

// rotationNote tells of each rotation whose objects are all gone, too, since no object says how that goes.
func (t *tenant) rotationNote() string {
	var note strings.Builder
	for _, c := range rotatables {
		if left, busy := c.stands(t); busy && len(left.uids) > 0 && !slices.ContainsFunc(t.queues[c.name].objects, left.names) {
			note.WriteString("; the rotation of " + c.what + " runs to its end without its CredentialRotation" + t.until(left))
		}
	}
	return note.String() + t.clusterNote() + t.encryptionNote()
}
