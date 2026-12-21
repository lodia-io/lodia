// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/cert"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	clientCAFile = "client-ca-file"
	// maxClientCAFileRaw is far above the bundle, whose few dozen certificates have under 64 KiB of PEM, and at most six times that as a JSON string.
	// What is longer holds more than the bundle, and is written over.
	maxClientCAFileRaw = 1 << 20
)

func clientCAFileEntry() entry {
	return entry{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "extension-apiserver-authentication"}
}

// clientTrust is the bundle that the tenant's own copy of the client CAs has to hold
// (docs/decisions/trust-ends-with-a-restart.md).
type clientTrust struct {
	stamp time.Time
	// bundle has the expired certificates, too, and valid has not.
	bundle, valid []*x509.Certificate
}

// clientTrust is nil where the bundle cannot be used, which CertificatesReady reports.
func (r *Reconciler) clientTrust(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*clientTrust, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ClientCASecret.Name(cp.Name)}
	// A copy may be out of date, so a live read confirms one that cannot be used.
	for _, reader := range []client.Reader{r.Secrets, r.Reader} {
		bundle := &corev1.Secret{}
		if err := reader.Get(ctx, key, bundle); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		if keptApart(bundle, cp) != "" {
			continue
		}
		if trust := clientTrustOf(bundle, r.Clock.Now()); trust != nil {
			return trust, nil
		}
	}
	return nil, nil
}

// clientTrustOf is nil also where one certificate does not parse, so that nothing is written which kube-apiserver would refuse.
func clientTrustOf(bundle *corev1.Secret, now time.Time) *clientTrust {
	stamp, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation])
	if err != nil {
		return nil
	}
	all, err := certs.ParseCerts(bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		return nil
	}
	valid := slices.DeleteFunc(slices.Clone(all), func(c *x509.Certificate) bool { return now.After(c.NotAfter) })
	if len(valid) == 0 {
		return nil
	}
	return &clientTrust{stamp: stamp, bundle: all, valid: valid}
}

// trustLook is what a pass found of the tenant's client-ca-file.
type trustLook struct {
	// stamp is that of the bundle that the file holds, nil where the pass has not found one.
	stamp   *metav1.Time
	refused *failure
	// waits says that the file could not be looked at yet.
	waits bool
	// after is when the pass has to come back for the file, zero where the next pass is soon enough.
	after time.Duration
}

// look makes the tenant's client-ca-file hold the bundle.
// The error is of a request without an answer.
func (r *Reconciler) look(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, trust *clientTrust) (trustLook, error) {
	if trust == nil {
		return trustLook{}, nil
	}
	// An older pod would put back what the bundle has dropped.
	c := cp.Status.Components
	rolled := c != nil && c.APIServer.ClientTrustReductionTime != nil && !c.APIServer.ClientTrustReductionTime.Time.Before(trust.stamp)
	// A pod of that roll may have started on the old bundle, before the kubelet updated it.
	left := max(trust.stamp.Add(r.SignerPropagation).Sub(r.Clock.Now()), 0)
	if !rolled || left > 0 {
		return trustLook{waits: true, after: left}, nil
	}
	found, err := trust.publish(ctx, tenant)
	switch {
	case err != nil:
		f := failed(clientCAFileEntry(), err)
		if f.verdict == "" {
			return trustLook{}, f
		}
		return trustLook{refused: f}, nil
	case !found:
		// kube-apiserver writes it again within a minute.
		return trustLook{after: waitPeriod}, nil
	}
	return trustLook{stamp: &metav1.Time{Time: trust.stamp}}, nil
}

// publish patches client-ca-file alone and never deletes the ConfigMap, without which its readers keep the trust that they loaded last
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/options/authentication.go#L370, https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/configmap_cafile_content.go#L145-L149, https://github.com/kubernetes/kubernetes/issues/140130).
// It says whether the ConfigMap is there.
func (t *clientTrust) publish(ctx context.Context, a tenantAPI) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, accessTimeout)
	defer cancel()
	body, err := a.read(ctx, clientCAFileEntry())
	if err != nil || body == nil || t.heldBy(body) {
		return body != nil, err
	}
	file, err := cert.EncodeCertificates(t.valid...)
	if err != nil {
		return false, err
	}
	patch, err := json.Marshal(map[string]any{"data": map[string]string{clientCAFile: string(file)}})
	if err != nil {
		return false, err
	}
	if err := a.merge(ctx, clientCAFileEntry(), patch); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return true, nil
}

// heldBy says whether client-ca-file holds every valid certificate of the bundle, and none that the bundle has not.
// It reads the file as kube-apiserver does, the CERTIFICATE blocks without headers.
// It compares bytes, so that nothing that the tenant wrote is parsed.
func (t *clientTrust) heldBy(body []byte) bool {
	file, err := tenantclient.Decode(body, nil, clientCAFileOf)
	if err != nil {
		return false
	}
	missing := slices.Clone(t.valid)
	for rest := []byte(*file); ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return len(missing) == 0
		}
		if block.Type != cert.CertificateBlockType || len(block.Headers) != 0 {
			continue
		}
		same := func(c *x509.Certificate) bool { return bytes.Equal(c.Raw, block.Bytes) }
		if !slices.ContainsFunc(t.bundle, same) {
			return false
		}
		missing = slices.DeleteFunc(missing, same)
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
