// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/cert"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	trustConfigMap = "extension-apiserver-authentication"
	clientCAFile   = "client-ca-file"
	// maxClientCAFileRaw bounds the client-ca-file PKI reads: the bundle holds
	// a few dozen certificates, under 64 KiB of PEM, which a JSON string
	// escapes to at most six times that, so a longer one holds more than the
	// bundle and is written over.
	maxClientCAFileRaw = 1 << 20
)

// trust makes the check of the tenant's ConfigMap that the bundle the pass
// leaves owes (trustOwed), once Workloads reports the API server rolled for
// its stamp and SignerPropagation has passed since it, so that every replica
// runs the bundle and adds back nothing it dropped, and then sets the
// bundle's published time to the pass's. It returns the tenant's refusal,
// false when the tenant did not answer, and true when the check is owed but
// waits for the roll or SignerPropagation, or waits for the API server to
// roll for a member restore that will owe it. It leaves in t.check what an
// owed check waits for, or how it went.
func (r *Reconciler) trust(ctx context.Context, t *tenant) (string, bool, bool, error) {
	name := t.secret(lodiav1alpha1.ClientCASecret)
	bundle := t.existing[name]
	stamp, owed, restoreWaits := t.trustOwed(bundle)
	if !owed {
		return "", true, restoreWaits, nil
	}
	if c := t.cp.Status.Components; c == nil || c.APIServer.ClientTrustReductionTime == nil || c.APIServer.ClientTrustReductionTime.Time.Before(stamp) {
		t.check = "the API server rolls for the bundle's stamp " + stamp.UTC().Format(time.RFC3339) + ", which status.components.apiServer.clientTrustReductionTime reports once no older pod is left"
		return "", true, true, nil
	}
	if due := stamp.Add(r.SignerPropagation); t.now.Before(due) {
		t.wakeAt(due)
		t.check = "the tenant's " + metav1.NamespaceSystem + "/" + trustConfigMap + " is checked at " + due.UTC().Format(time.RFC3339)
		return "", true, true, nil
	}
	encoded := data(bundle, lodiav1alpha1.CACertKey)
	trusted := certificatesOf(encoded)
	if len(trusted) == 0 {
		return "", true, false, nil
	}
	refused, missing, err := r.publish(ctx, t, trusted)
	switch {
	case refused != "":
		t.check = "the tenant refuses the check of its " + metav1.NamespaceSystem + "/" + trustConfigMap + ": " + refused
		return refused, true, false, err
	case err != nil:
		t.check = "the tenant has not answered the check of its " + metav1.NamespaceSystem + "/" + trustConfigMap + "; the error is in the log"
		return "", false, false, err
	case missing:
		t.check = "the tenant's " + metav1.NamespaceSystem + "/" + trustConfigMap + " is missing; kube-apiserver writes it again, and PKI checks it then"
		return "", true, false, nil
	}
	annotations := map[string]string{
		lodiav1alpha1.ClientTrustReductionTimeAnnotation: bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation],
		lodiav1alpha1.ClientTrustPublishedTimeAnnotation: t.now.UTC().Format(time.RFC3339),
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: encoded}, nil, annotations, false)
	return "", true, false, nil
}

// publish writes trusted, the bundle's certificates and nothing else of it,
// into client-ca-file of the tenant's ConfigMap as lodia:operator where that
// does not hold exactly them, with a merge patch of that key alone, and never
// deletes the ConfigMap, whose readers keep the trust they last loaded while
// it is absent
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/options/authentication.go#L370,
// https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/configmap_cafile_content.go#L145-L149,
// https://github.com/kubernetes/kubernetes/issues/140130). It returns the
// tenant's refusal, and whether the ConfigMap is missing, which kube-apiserver
// writes again and which leaves the check owed.
func (r *Reconciler) publish(ctx context.Context, t *tenant, trusted []*x509.Certificate) (string, bool, error) {
	operator, err := r.clientOf(client.ObjectKeyFromObject(t.cp), t.existing[t.secret(lodiav1alpha1.LodiaKubeconfigSecret)].Data[lodiav1alpha1.KubeconfigKey])
	if err != nil {
		return "", false, err
	}
	ctx, cancel := context.WithTimeout(ctx, bindTimeout)
	defer cancel()
	body, err := operator.Do(ctx, operator.Get().Prefix("api", "v1").Namespace(metav1.NamespaceSystem).Resource("configmaps").Name(trustConfigMap))
	if err == nil && !holdsExactly(body, trusted) {
		var file, patch []byte
		if file, err = cert.EncodeCertificates(trusted...); err != nil {
			return "", false, err
		}
		if patch, err = json.Marshal(map[string]any{"data": map[string]string{clientCAFile: string(file)}}); err != nil {
			return "", false, err
		}
		_, err = operator.Do(ctx, operator.Patch(types.MergePatchType).Prefix("api", "v1").Namespace(metav1.NamespaceSystem).Resource("configmaps").Name(trustConfigMap).
			VersionedParams(&metav1.PatchOptions{FieldManager: fieldManager}, metav1.ParameterCodec).Body(patch))
	}
	switch {
	case apierrors.IsNotFound(err):
		return "", true, nil
	case apistatus.Refused(err):
		return tenantclient.Refused(err), false, fmt.Errorf("check ConfigMap %s/%s: %w", metav1.NamespaceSystem, trustConfigMap, err)
	case err != nil:
		return "", false, fmt.Errorf("check ConfigMap %s/%s: %w", metav1.NamespaceSystem, trustConfigMap, err)
	}
	return "", false, nil
}

// certificatesOf is the certificates of encoded, none when one of them does
// not parse, so that no bundle kube-apiserver would refuse is written.
func certificatesOf(encoded []byte) []*x509.Certificate {
	trusted, err := certs.ParseCerts(encoded)
	if err != nil {
		return nil
	}
	return trusted
}

// trustOwed says whether bundle owes a check of the tenant's ConfigMap, and
// for which stamp: while it carries a stamp and its published time is absent,
// not later than the stamp, or earlier than a member restore that
// status.memberRestore records and the API server has rolled for, since a
// member restored from its snapshots loses PKI's write with the rest. It says
// too whether such a restore waits for that roll, after which it owes one.
func (t *tenant) trustOwed(bundle *corev1.Secret) (time.Time, bool, bool) {
	if bundle == nil {
		return time.Time{}, false, false
	}
	stamp, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation])
	if err != nil {
		return time.Time{}, false, false
	}
	published, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation])
	if err != nil || !published.After(stamp) {
		return stamp, true, false
	}
	restore, components := t.cp.Status.MemberRestore.DetectionTime, t.cp.Status.Components
	rolled := components != nil && components.APIServer.MemberRestoreDetectionTime != nil && !components.APIServer.MemberRestoreDetectionTime.Before(&restore)
	later := !restore.IsZero() && published.Before(restore.Time)
	return stamp, later && rolled, later && !rolled
}

// holdsExactly says whether body, the tenant's ConfigMap, holds in
// client-ca-file the certificates of trusted and no other, read as
// kube-apiserver reads them: the CERTIFICATE blocks without headers. A block
// is compared by its bytes, so nothing the tenant wrote is parsed.
func holdsExactly(body []byte, trusted []*x509.Certificate) bool {
	file, err := tenantclient.Decode(body, nil, clientCAFileOf)
	if err != nil {
		return false
	}
	held := make([]bool, len(trusted))
	for rest := []byte(*file); ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return !slices.Contains(held, false)
		}
		if block.Type != cert.CertificateBlockType || len(block.Headers) != 0 {
			continue
		}
		i := slices.IndexFunc(trusted, func(c *x509.Certificate) bool { return bytes.Equal(c.Raw, block.Bytes) })
		if i < 0 {
			return false
		}
		held[i] = true
	}
}

func clientCAFileOf(body []byte) (*string, error) {
	var file string
	err := jsonscan.Walk("the ConfigMap", body, func(key, value []byte) error {
		if string(key) != "data" {
			return nil
		}
		return jsonscan.Walk("data", value, func(key, value []byte) (err error) {
			if string(key) == clientCAFile {
				file, err = jsonscan.Text("data."+clientCAFile, value, maxClientCAFileRaw)
			}
			return err
		})
	})
	return &file, err
}
