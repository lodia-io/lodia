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
	// maxClientCAFileRaw is far above the bundle, whose few dozen certificates
	// have under 64 KiB of PEM, and at most six times that as a JSON string.
	// What is longer holds more than the bundle, and is written over.
	maxClientCAFileRaw = 1 << 20
)

// trust makes the third step of docs/decisions/trust-ends-with-a-restart.md. It
// returns the tenant's refusal, false where the tenant gave no answer, and
// whether the step has to wait.
func (r *Reconciler) trust(ctx context.Context, t *tenant) (string, bool, bool, error) {
	name := t.secret(lodiav1alpha1.ClientCASecret)
	bundle := t.existing[name]
	stamp, owed, restoreWaits := t.trustOwed(bundle)
	if !owed {
		return "", true, restoreWaits, nil
	}
	// An older pod would put back what the bundle has dropped.
	if c := t.cp.Status.Components; c == nil || c.APIServer.ClientTrustReductionTime == nil || c.APIServer.ClientTrustReductionTime.Time.Before(stamp) {
		t.check = "the API server rolls for the bundle's stamp " + stamp.UTC().Format(time.RFC3339) + ", which status.components.apiServer.clientTrustReductionTime reports once no older pod is left"
		return "", true, true, nil
	}
	// A pod of that roll may have started on the old bundle, before the kubelet
	// updated it.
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

// publish patches client-ca-file alone and never deletes the ConfigMap, without
// which its readers keep the trust that they loaded last
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/options/authentication.go#L370,
// https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/configmap_cafile_content.go#L145-L149,
// https://github.com/kubernetes/kubernetes/issues/140130).
// It returns the tenant's refusal, and whether the ConfigMap is missing.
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

// certificatesOf is empty where one of them does not parse, so that nothing is
// written which kube-apiserver would refuse.
func certificatesOf(encoded []byte) []*x509.Certificate {
	trusted, err := certs.ParseCerts(encoded)
	if err != nil {
		return nil
	}
	return trusted
}

// trustOwed says for which stamp the tenant's ConfigMap has to be written, and
// whether it has to be. A member restored from its snapshots has lost PKI's
// write, which is owed again once the API server has rolled for the restore.
// Until then the last result is true.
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

// holdsExactly reads client-ca-file as kube-apiserver does, the CERTIFICATE
// blocks without headers. It compares bytes, so that nothing that the tenant
// wrote is parsed.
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
