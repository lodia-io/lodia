// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package pki has the certificates and keys of a ControlPlane, as a part of the builder of internal/controller/controlplane, and the controllers of what is handed out of them.
package pki

import (
	"cmp"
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
	"go.lodia.io/lodia/internal/ownership"
)

const kind = "ControlPlane"

// Part writes the certificates and keys of a ControlPlane for the builder, and drives its CredentialRotations.
type Part struct {
	client.Client
	// Reader must not be a cache: the manager's has no data of a Secret.
	Reader client.Reader
	Events events.EventRecorder
	// LeafLifetime is the kubelet signer's and the request CA's as well.
	LeafLifetime time.Duration
	CALifetime   time.Duration
	// SignerPropagation is how long a change of a Secret may take to reach every API server: the kubelet's update of the mounted file, and the reload.
	// A new signer waits that long before it signs (docs/decisions/a-new-ca-signs-at-once.md).
	SignerPropagation time.Duration
	// PolicyGrace is how much younger than the admission policy and its binding an object has to be: each API server enforces them only once it has loaded them.
	PolicyGrace time.Duration
	Clock       clock.PassiveClock
}

// run goes over everything once, and returns no answer where it could not look.
// All that it goes by is in inputs, but for the times and three reads: a rotation's admission policy, a Backup's Secret of keys, and a Secret without the label.
// Each read ends in a write or without True, and so in another run.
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
	var err error
	if t.clusterQueue, err = r.readQueue(ctx, t, t.clusterRecord(), lodiav1alpha1.RotationCredentialClusterCA, objects); err != nil {
		return nil, err
	}
	for _, c := range internalCAs {
		if t.internalQueues[c.name], err = r.readQueue(ctx, t, t.internalRecord(c), c.credential, objects); err != nil {
			return nil, err
		}
	}
	if t.clientQueue, err = r.readQueue(ctx, t, t.clientRecord(), lodiav1alpha1.RotationCredentialClientCA, objects); err != nil {
		return nil, err
	}
	if t.signerQueue, err = r.readQueue(ctx, t, t.signerRecord().record, lodiav1alpha1.RotationCredentialKubeletSigner, objects); err != nil {
		return nil, err
	}
	if t.requestQueue, err = r.readQueue(ctx, t, t.requestRecord(), lodiav1alpha1.RotationCredentialKubeconfigRequestCA, objects); err != nil {
		return nil, err
	}
	if t.keyQueue, err = r.readQueue(ctx, t, readKeys(t.existing[t.secret(lodiav1alpha1.ServiceAccountKeysSecret)]).record, lodiav1alpha1.RotationCredentialServiceAccountKey, objects); err != nil {
		return nil, err
	}
	if t.encryptionQueue, err = r.readQueue(ctx, t, readEncryption(t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)]).record, lodiav1alpha1.RotationCredentialEncryptionKey, objects); err != nil {
		return nil, err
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
	answer.notAfter = t.notAfter()
	var internal []error
	for _, c := range internalCAs {
		internal = append(internal, r.reportQueue(ctx, t, t.internalQueues[c.name], r.internalStands(t, c)))
	}
	return answer, errors.Join(t.writeErr, r.reportQueue(ctx, t, t.clusterQueue, r.clusterStands(t)), errors.Join(internal...), r.reportQueue(ctx, t, t.clientQueue, r.clientStands(t)), r.reportQueue(ctx, t, t.signerQueue, r.signerStands(t)), r.reportQueue(ctx, t, t.requestQueue, r.requestStands(t)), r.reportQueue(ctx, t, t.keyQueue, r.keyStands(t)), r.reportQueue(ctx, t, t.encryptionQueue, t.encryptionStands()))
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

func (t *tenant) missingCAMessage() string {
	missing := t.missingCAs
	if t.signerWithoutBundle {
		missing = append(slices.Clone(missing), "kubelet-signer")
	}
	var message strings.Builder
	message.WriteString("missing or unreadable CA key: " + strings.Join(missing, ", "))
	if !slices.Equal(missing, []string{clusterCA}) {
		message.WriteString("; nothing it signs is written")
	}
	if slices.Contains(t.missingCAs, clusterCA) {
		message.WriteString("; put the newest copy of " + t.name("cakey-"+clusterCA) + " back, or have a CredentialRotation of the cluster CA with ifLost Replace" + t.clusterCost() + ", see " + lostKeys)
	}
	if slices.Contains(t.missingCAs, clientCA) {
		message.WriteString("; put the newest copy of " + t.secret(contract.ClientCAKeySecret) + " back, or have a CredentialRotation of the client CA with ifLost Replace")
	}
	for _, c := range internalCAs {
		if slices.Contains(t.missingCAs, c.name) {
			message.WriteString("; put the newest copy of " + t.name("cakey-"+c.name) + " back, or have a CredentialRotation of the " + c.name + " CA with ifLost Replace" + c.cost)
		}
	}
	if t.signerWithoutBundle {
		bundle := t.secret(lodiav1alpha1.ClientCASecret)
		fmt.Fprintf(&message, "; %s holds no usable signer, and %s is gone or holds no certificate: restore %s, see "+lostKeys, t.secret(lodiav1alpha1.KubeletSignerSecret), bundle, bundle)
	}
	return message.String()
}

func (t *tenant) unreadableMessage() string {
	if len(t.unreadable) == 0 {
		return t.keyLacked()
	}
	message := "missing or unreadable: " + strings.Join(t.unreadable, ", ")
	if name := t.secret(lodiav1alpha1.EncryptionConfigSecret); slices.Contains(t.unreadable, name) {
		message += "; restore " + name + ": Lodia makes no other key in its place"
	}
	if name := t.secret(lodiav1alpha1.ServiceAccountKeysSecret); slices.Contains(t.unreadable, name) {
		message += "; put the newest copy of " + name + " back, or have a CredentialRotation of the ServiceAccount key with ifLost Replace, which refuses every token of the old one at once, see " + lostKeys
	}
	if t.lackedKey != "" {
		message += "; " + t.keyLacked()
	}
	return message
}

// putBack asks for the owner, since a restored ControlPlane adopts no Secret that it does not control.
func (t *tenant) putBack() string {
	return fmt.Sprintf("; put a Secret of this ControlPlane's back labelled %s=%s, with metadata.ownerReferences naming it, UID %s, as its controller", lodiav1alpha1.ControlPlaneLabel, t.cp.Name, t.cp.UID)
}

// certificatesReady counts a failed write as what it would have changed.
func (t *tenant) certificatesReady() metav1.Condition {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionFalse}
	signerLost := t.signer.own != nil && t.signer.pair == nil
	switch {
	case len(t.missingCAs) > 0 || t.signerWithoutBundle:
		c.Reason, c.Message = lodiav1alpha1.ReasonCAMissing, t.missingCAMessage()
		if len(t.unreadable) > 0 || t.lackedKey != "" {
			c.Message += "; " + t.unreadableMessage()
		}
		// The page that the message of the cluster CA links has it.
		if !slices.Contains(t.missingCAs, clusterCA) {
			c.Message += t.putBack()
		}
	case len(t.unreadable) > 0 || t.lackedKey != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonSecretUnreadable, t.unreadableMessage()+t.putBack()
	case len(t.pending) > 0 || signerLost || t.etcdPairAwaited:
		var issuing []string
		if len(t.pending) > 0 {
			issuing = append(issuing, "not written yet: "+listed(t.pending)+"; "+apistatus.Failure(t.writeErr))
		}
		if signerLost {
			issuing = append(issuing, t.nextSigner())
		}
		if t.etcdPairAwaited {
			issuing = append(issuing, t.secret(lodiav1alpha1.APIServerEtcdClientSecret)+" is lost or has ended; the new etcd CA signs it once every member of etcd trusts that CA, see DatastoreReady")
		}
		c.Reason, c.Message = lodiav1alpha1.ReasonIssuing, strings.Join(issuing, "; ")
	case t.restoreFailed != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonRestoreFailed, t.restoreFailed
	case t.apiServerHost == "" || t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && t.tunnelHost == "":
		c.Reason, c.Message = lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint is not published yet"
	case t.waitingForBackup != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonWaitingForBackup, t.waitingForBackup
	default:
		c.Status, c.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonIssued
		c.Message = cmp.Or(t.etcdAwaits, "every certificate verifies and is valid beyond its renewal time") + t.rotationNote()
	}
	return c
}

func (t *tenant) nextSigner() string {
	if t.promotion.IsZero() {
		return t.secret(lodiav1alpha1.KubeletSignerSecret) + " holds no usable signer; its successor signs once every API server trusts it"
	}
	return t.secret(lodiav1alpha1.KubeletSignerSecret) + " holds no usable signer; its successor signs from " + rfc3339(t.promotion) + " on"
}

func (t *tenant) controlledElsewhere() metav1.Condition {
	held := make([]string, 0, len(t.foreign))
	for _, f := range t.foreign {
		held = append(held, ownership.ControlledBy("Secret "+f.name, &f.owner))
	}
	gone := "that is gone"
	if len(held) > 1 {
		gone = "those are gone"
	}
	return metav1.Condition{
		Type:    lodiav1alpha1.ConditionCertificatesReady,
		Status:  metav1.ConditionFalse,
		Reason:  lodiav1alpha1.ReasonSecretsControlledElsewhere,
		Message: listed(held) + "; Lodia writes no certificate until " + gone + ", and a deleted ControlPlane's goes by itself",
	}
}

func (t *tenant) secretsExist() metav1.Condition {
	message := "a restored ControlPlane adopts no Secret it does not control: " + listed(t.unadopted) + "; nothing is written until they are deleted"
	if !t.seen.NoEtcdYet {
		message += fmt.Sprintf(", or, for a Secret of this ControlPlane's own that was put back, until its metadata.ownerReferences name this ControlPlane, UID %s, as its controller", t.cp.UID)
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
