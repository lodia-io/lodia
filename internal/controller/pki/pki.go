// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package pki has the certificates and keys of a ControlPlane, as a part of the builder of internal/controller/controlplane, and the controllers of what is handed out of them.
package pki

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
)

const kind = "ControlPlane"

// Part writes the certificates and keys of a ControlPlane for the builder, and drives its CredentialRotations.
type Part struct {
	client.Client
	// Reader must not be a cache: the manager's has no data of a Secret.
	Reader client.Reader
	Events events.EventRecorder
	// LeafLifetime is the kubelet signer's and the request CA's as well, and TrustAnchorLifetime the cluster CA's.
	LeafLifetime        time.Duration
	CALifetime          time.Duration
	TrustAnchorLifetime time.Duration
	CAExpiryNotice      time.Duration
	// SignerPropagation is how long a change of the client CA bundle may take to reach every API server: the kubelet's update of the mounted file, and the reload.
	// A new signer waits that long before it signs (docs/decisions/staged-credential-rotation.md).
	SignerPropagation time.Duration
	// PolicyGrace is how much younger than the admission policy and its binding an object has to be: each API server enforces them only once it has loaded them.
	PolicyGrace time.Duration
	Clock       clock.PassiveClock
}

// run goes over everything once, and returns no answer where it could not look.
// All that it goes by is in inputs, but for the time and three reads: a rotation's admission policy, a Backup's Secret of keys, and a Secret without the label.
// Each ends in a write or without True, and so in another run.
// A Secret without the label that the run deletes, or finds on its way out, brings none, and needs none.
func (r *Part) run(ctx context.Context, t *tenant, objects []lodiav1alpha1.CredentialRotation) (*Answer, error) {
	if err := r.read(ctx, t); err != nil {
		return nil, err
	}
	if len(t.foreign) > 0 || len(t.unadopted) > 0 {
		blocked := t.controlledElsewhere()
		if len(t.foreign) == 0 {
			blocked = t.secretsExist()
		}
		answer := t.answer(blocked)
		answer.blocked = true
		return answer, r.waitRotations(ctx, t.cp, objects, lodiav1alpha1.ReasonWaitingForCertificates, "none of ControlPlane "+t.cp.Name+"'s certificates and keys is written: CertificatesReady is "+blocked.Reason)
	}
	t.readRotation()
	for _, rot := range t.rotations() {
		if err := r.decide(ctx, t, rot, objects); err != nil {
			return nil, err
		}
	}
	if err := r.backupKeys(ctx, t); err != nil {
		return nil, err
	}
	if err := r.issue(ctx, t); err != nil {
		return nil, err
	}
	// What the run went by has changed since.
	if consistency.Overtaken(t.writeErr) {
		return nil, t.writeErr
	}
	answer := t.answer(t.certificatesReady())
	answer.validity, answer.notAfter = t.caValidity(r.CAExpiryNotice), t.notAfter()
	return answer, errors.Join(t.writeErr, r.reportRotations(ctx, t))
}

// Wait tells the rotations of a ControlPlane that is paused or being deleted, for which there is no answer.
func (r *Part) Wait(ctx context.Context, cp *lodiav1alpha1.ControlPlane) error {
	objects, err := rotationsIn(ctx, r.Client, cp.Namespace, cp.Name)
	if err != nil {
		return err
	}
	if !cp.DeletionTimestamp.IsZero() {
		return r.waitRotations(ctx, cp, objects, lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+cp.Name+" is being deleted, and its Secrets with it")
	}
	return r.waitRotations(ctx, cp, objects, lodiav1alpha1.ReasonPaused, "ControlPlane "+cp.Name+" is paused: none of its certificates and keys is written, and the rotation goes on once spec.paused is false")
}

var trustedBy = map[string]string{
	clusterCA:    "which every node and every kubeconfig handed out trusts",
	clientCA:     "whose certificates every kubelet presents",
	frontProxyCA: "which the tenant's aggregated API servers trust",
	etcdCA:       "whose members trust only that CA",
	tunnelCA:     "whose certificate apiserver-proxy presents on every node",
}

// missingCAMessage leaves the kubelet signer out for CAValidityAcceptable, where signer is false.
func (t *tenant) missingCAMessage(signer bool) string {
	missing := t.missingCAs
	signer = signer && t.signerWithoutBundle > 0
	if signer {
		missing = append(slices.Clone(missing), "kubelet-signer")
	}
	var message strings.Builder
	message.WriteString("missing or unreadable CA key: " + strings.Join(missing, ", ") + "; restore it, nothing it signs is written")
	if slices.Contains(t.missingCAs, clientCA) {
		message.WriteString(t.clientCAWay(true) + ", and a copy of " + t.secret(contract.ClientCAKeySecret) + " taken before its last rotation is not the way back")
	}
	for _, ca := range t.bareCAs {
		key := t.name("cakey-" + ca.ca)
		fmt.Fprintf(&message, "; %s and %s are gone while etcd generation %d exists, %s: restore %s from a copy", key, t.secret(ca.bundle), t.bareGeneration, trustedBy[ca.ca], key)
		if ca.ca == clientCA {
			message.WriteString(", and Lodia then writes " + t.secret(lodiav1alpha1.ClientCASecret) + " again from its records or names what it needs")
		}
	}
	if signer {
		bundle := t.secret(lodiav1alpha1.ClientCASecret)
		fmt.Fprintf(&message, "; %s holds no usable signer and %s is gone or holds no certificate while etcd generation %d exists, whose certificates every kubelet presents: restore %s from the tenant's client-ca-file, or, for a client CA of one's own, write that CA's certificate into it",
			t.secret(lodiav1alpha1.KubeletSignerSecret), bundle, t.signerWithoutBundle, bundle)
	}
	return message.String()
}

// clientCAWay is what mends a client CA whose key is lost, or that has expired or is about to, by where its rotation stands.
func (t *tenant) clientCAWay(lost bool) string {
	left := t.rotated(&t.clientRotation)
	back := ""
	if !t.bundleStored() {
		back = " once " + t.secret(lodiav1alpha1.ClientCASecret) + " is back"
	}
	driver := slices.IndexFunc(t.clientRotation.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.request.uid && !final(&o, t.cp)
	})
	switch {
	case left.staged != nil:
		return "; the rotation of the client CA under way replaces it" + back
	case len(left.replaced) > 0 && lost:
		return "; the rotation of the client CA under way waits for the copy of " + t.secret(contract.ClientCAKeySecret) + " taken once it held replaced.crt, when the rotation read Prepared: put that copy back"
	// A new object would be refused beside this one.
	case driver >= 0 && lost:
		return "; the rotation of the client CA, which CredentialRotation " + t.clientRotation.objects[driver].Name + " drives, waits for the copy of " + t.secret(contract.ClientCAKeySecret) + " taken once it held the new client CA and no replaced.crt, when the rotation read Completing: put that copy back"
	case len(left.replaced) > 0 || driver >= 0:
		return "; a CredentialRotation of the client CA replaces it once the rotation under way has ended"
	}
	return "; a CredentialRotation of the client CA replaces it" + back
}

func (t *tenant) unreadableMessage() string {
	return "missing or unreadable: " + strings.Join(t.unreadable, ", ") + "; restore it, Lodia never replaces a key it cannot read nor makes one beside an etcd generation"
}

// putBack asks for the owner, since a restored ControlPlane adopts no Secret that it does not control.
func (t *tenant) putBack() string {
	return fmt.Sprintf("; put a Secret of this ControlPlane's back labelled %s=%s, with metadata.ownerReferences naming it, UID %s, as its controller", lodiav1alpha1.ControlPlaneLabel, t.cp.Name, t.cp.UID)
}

// certificatesReady counts a failed write as what it would have changed.
func (t *tenant) certificatesReady() metav1.Condition {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionFalse}
	switch {
	case len(t.missingCAs) > 0 || t.signerWithoutBundle > 0:
		c.Reason, c.Message = lodiav1alpha1.ReasonCAMissing, t.missingCAMessage(true)
		if len(t.unreadable) > 0 {
			c.Message += "; " + t.unreadableMessage()
		}
		c.Message += t.putBack()
	case len(t.expiredCAs) > 0:
		c.Reason, c.Message = lodiav1alpha1.ReasonCAExpired, "expired CA: "+strings.Join(t.expiredCAs, ", ")+"; nothing it signs is written"
		if slices.Contains(t.expiredCAs, clientCA) {
			c.Message += t.clientCAWay(false) + ", and every node joins again"
		}
	case len(t.unreadable) > 0:
		c.Reason, c.Message = lodiav1alpha1.ReasonSecretUnreadable, t.unreadableMessage()+t.putBack()
	case len(t.pending) > 0 || t.signerLost:
		var issuing []string
		if len(t.pending) > 0 {
			issuing = append(issuing, "not written yet: "+listed(t.pending)+"; "+apistatus.Failure(t.writeErr))
		}
		if t.signerLost {
			issuing = append(issuing, t.stagedSigner())
		}
		c.Reason, c.Message = lodiav1alpha1.ReasonIssuing, strings.Join(issuing, "; ")
	case t.restoreFailed != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonRestoreFailed, t.restoreFailed
	case t.apiServerHost == "" || t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && t.tunnelHost == "":
		c.Reason, c.Message = lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint is not published yet"
	case t.waitingForBackup != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonWaitingForBackup, t.waitingForBackup
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "every certificate verifies and is valid beyond its renewal time"+t.rotationNote()
	}
	return c
}

// caValidity is nil where the run did not get to every CA.
func (t *tenant) caValidity(notice time.Duration) *metav1.Condition {
	c := &metav1.Condition{Type: lodiav1alpha1.ConditionCAValidityAcceptable, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonValid, Message: "no CA expires within " + notice.String(), ObservedGeneration: t.cp.Generation}
	if t.gated {
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, lodiav1alpha1.ReasonWaitingForBackup, "the restore issues no CA until it has the keys of Backup "+t.cp.Spec.RestoreFrom.BackupRef.Name+"; CertificatesReady says why it has none"
		return c
	}
	var expiring []string
	way := ""
	bundles := caBundles(t.cp)
	if len(t.caCerts)+len(t.missingCAs) < len(bundles) {
		return nil
	}
	for _, ca := range bundles {
		if cert := t.caCerts[ca.ca]; cert != nil && cert.NotAfter.Sub(t.now) <= notice {
			expiring = append(expiring, ca.ca+" CA at "+cert.NotAfter.UTC().Format(time.RFC3339))
			if ca.ca == clientCA {
				way = t.clientCAWay(false)
			}
		}
	}
	switch {
	case len(expiring) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, lodiav1alpha1.ReasonCAExpiring, "expiring within "+notice.String()+": "+strings.Join(expiring, ", ")+way
	case len(t.missingCAs) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, lodiav1alpha1.ReasonCAMissing, t.missingCAMessage(false)
	}
	return c
}

func (t *tenant) stagedSigner() string {
	if t.promotion.IsZero() {
		return t.secret(lodiav1alpha1.KubeletSignerSecret) + " holds no usable signer; its successor is written once " + t.secret(lodiav1alpha1.ClientCASecret) + " trusts it"
	}
	return t.secret(lodiav1alpha1.KubeletSignerSecret) + " holds no usable signer; its successor is written at " + t.promotion.UTC().Format(time.RFC3339)
}

func (t *tenant) controlledElsewhere() metav1.Condition {
	held := make([]string, 0, len(t.foreign))
	for _, f := range t.foreign {
		held = append(held, fmt.Sprintf("%s by %s %s (UID %s)", f.name, f.owner.Kind, f.owner.Name, f.owner.UID))
	}
	return metav1.Condition{
		Type:    lodiav1alpha1.ConditionCertificatesReady,
		Status:  metav1.ConditionFalse,
		Reason:  lodiav1alpha1.ReasonSecretsControlledElsewhere,
		Message: "another owner keeps " + listed(held) + "; nothing is written until they are gone: the garbage collector deletes a previous ControlPlane's, any other owner's need a person",
	}
}

func (t *tenant) secretsExist() metav1.Condition {
	message := "a restored ControlPlane adopts no Secret it does not control: " + listed(t.unadopted) + "; nothing is written until they are deleted"
	if g := t.controlledEtcdGeneration(); g > 0 {
		message += fmt.Sprintf(", or, for a Secret of this ControlPlane's own put back beside its etcd generation %d, until its metadata.ownerReferences name this ControlPlane, UID %s, as its controller", g, t.cp.UID)
	}
	return metav1.Condition{
		Type:    lodiav1alpha1.ConditionCertificatesReady,
		Status:  metav1.ConditionFalse,
		Reason:  lodiav1alpha1.ReasonSecretsExist,
		Message: message,
	}
}

func listed(items []string) string {
	items = slices.Sorted(slices.Values(items))
	if len(items) <= 5 {
		return strings.Join(items, ", ")
	}
	return strings.Join(items[:5], ", ") + " and " + strconv.Itoa(len(items)-5) + " more"
}
