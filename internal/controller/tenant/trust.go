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
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

// maxCAFileRaw is far above a bundle, whose few dozen certificates have under 64 KiB of PEM, and at most six times that as a JSON string.
// What is longer holds more than the bundle.
const maxCAFileRaw = 1 << 20

func trustEntry() entry {
	return entry{Version: "v1", Kind: "ConfigMap", Namespace: metav1.NamespaceSystem, Name: "extension-apiserver-authentication"}
}

// trust is what the tenant's own copies of two bundles have to hold
// (docs/decisions/trust-ends-with-a-restart.md).
type trust struct {
	// stamp is the later one of the bundles'.
	stamp time.Time
	files []caFile
}

// caFile is a bundle under the name that it has in the ConfigMap.
type caFile struct {
	name   string
	secret lodiav1alpha1.Secret
	// bundle has the expired certificates, too, and valid has not.
	bundle, valid []*x509.Certificate
}

// trust is nil where a bundle cannot be used, which CertificatesReady reports.
func (r *Reconciler) trust(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*trust, error) {
	out := &trust{files: []caFile{{name: "client-ca-file", secret: lodiav1alpha1.ClientCASecret}, {name: "requestheader-client-ca-file", secret: lodiav1alpha1.FrontProxyCASecret}}}
	for i := range out.files {
		stamp, err := r.readBundle(ctx, cp, &out.files[i])
		if err != nil || stamp.IsZero() {
			return nil, err
		}
		if stamp.After(out.stamp) {
			out.stamp = stamp
		}
	}
	return out, nil
}

// readBundle fills f and returns the bundle's time, zero where it cannot be used.
func (r *Reconciler) readBundle(ctx context.Context, cp *lodiav1alpha1.ControlPlane, f *caFile) (time.Time, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: f.secret.Name(cp.Name)}
	// A copy may be out of date, so a live read confirms one that cannot be used.
	for _, reader := range []client.Reader{r.Secrets, r.Reader} {
		bundle := &corev1.Secret{}
		if err := reader.Get(ctx, key, bundle); err != nil {
			return time.Time{}, client.IgnoreNotFound(err)
		}
		if keptApart(bundle, cp) != "" {
			continue
		}
		if stamp := f.read(bundle, r.Clock.Now()); !stamp.IsZero() {
			return stamp, nil
		}
	}
	return time.Time{}, nil
}

// read takes no bundle of which one certificate does not parse, so that nothing is written which kube-apiserver would refuse.
func (f *caFile) read(bundle *corev1.Secret, now time.Time) time.Time {
	all, err := certs.ParseCerts(bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		return time.Time{}
	}
	f.bundle = all
	f.valid = slices.DeleteFunc(slices.Clone(all), func(c *x509.Certificate) bool { return now.After(c.NotAfter) })
	return contract.RestartTime(bundle.Annotations)
}

// trustLook is what a pass found of the tenant's own copies.
type trustLook struct {
	// stamp is that of the trust that they hold, nil where the pass has not found it.
	stamp   *metav1.Time
	refused *failure
	// after is when the pass has to come back for them, zero where the next pass is soon enough.
	after time.Duration
}

// look makes the tenant's own copies hold the bundles.
// The error is of a request without an answer.
func (r *Reconciler) look(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, trust *trust) (trustLook, error) {
	if trust == nil {
		return trustLook{}, nil
	}
	// An older pod would put back what a bundle has dropped.
	c := cp.Status.Components
	rolled := c != nil && c.APIServer.RestartTime != nil && !c.APIServer.RestartTime.Time.Before(trust.stamp)
	// A pod of that roll may have started on an old bundle, before the kubelet updated it.
	left := max(trust.stamp.Add(r.SignerPropagation).Sub(r.Clock.Now()), 0)
	if !rolled || left > 0 {
		return trustLook{after: left}, nil
	}
	found, err := trust.publish(ctx, tenant)
	switch {
	case err != nil:
		f := failed(trustEntry(), err)
		if f.verdict == "" {
			return trustLook{}, f
		}
		return trustLook{refused: f}, nil
	case !found:
		// kube-apiserver writes it again within a minute.
		return trustLook{after: r.ApplyPeriod}, nil
	}
	return trustLook{stamp: &metav1.Time{Time: trust.stamp}}, nil
}

// publish patches the files alone that differ, and never deletes the ConfigMap, without which its readers keep the trust that they loaded last
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/options/authentication.go#L370, https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/configmap_cafile_content.go#L145-L149, https://github.com/kubernetes/kubernetes/issues/140130).
// It says whether the ConfigMap is there.
func (t *trust) publish(ctx context.Context, a tenantAPI) (bool, error) {
	body, err := a.read(ctx, trustEntry())
	if err != nil || body == nil {
		return false, err
	}
	files := map[string]string{}
	for _, f := range t.files {
		if f.heldBy(body) {
			continue
		}
		file, err := cert.EncodeCertificates(f.valid...)
		if err != nil {
			return false, err
		}
		files[f.name] = string(file)
	}
	if len(files) == 0 {
		return true, nil
	}
	patch, err := json.Marshal(map[string]any{"data": files})
	if err != nil {
		return false, err
	}
	if err := a.merge(ctx, trustEntry(), patch); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return true, nil
}

// heldBy says whether the tenant's file holds every valid certificate of the bundle, and none that the bundle has not.
// It reads the file as kube-apiserver does, the CERTIFICATE blocks without headers.
// It compares bytes, so that nothing that the tenant wrote is parsed.
func (f *caFile) heldBy(body []byte) bool {
	file, err := tenantclient.Decode(body, nil, fileOf(f.name))
	if err != nil {
		return false
	}
	missing := slices.Clone(f.valid)
	for rest := []byte(*file); ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return len(missing) == 0
		}
		if block.Type != cert.CertificateBlockType || len(block.Headers) != 0 {
			continue
		}
		same := func(c *x509.Certificate) bool { return bytes.Equal(c.Raw, block.Bytes) }
		if !slices.ContainsFunc(f.bundle, same) {
			return false
		}
		missing = slices.DeleteFunc(missing, same)
	}
}

// fileOf reads the CA file that a ConfigMap has under name.
func fileOf(name string) func(body []byte) (*string, error) {
	return func(body []byte) (*string, error) {
		var file string
		err := jsonscan.Walk("the ConfigMap", body, func(key, value []byte) error {
			if string(key) != "data" {
				return nil
			}
			return jsonscan.Walk("data", value, func(key, value []byte) (err error) {
				if string(key) == name {
					file, err = jsonscan.Text("data."+name, value, maxCAFileRaw)
				}
				return err
			})
		})
		return &file, err
	}
}
