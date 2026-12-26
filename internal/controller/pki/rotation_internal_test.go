// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func TestARotationEndsOnlyByTheReportOfTheBundleWithoutTheOldCA(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	now := stamp.Add(time.Hour)
	newCA := func(name string) *certs.Certificate {
		t.Helper()
		ca, err := certs.NewCA(name, stamp, 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return ca
	}
	client, requests := newCA("client-ca@2"), newCA("kubeconfig-requests-ca@2")
	o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "rotate", UID: "rotate-uid"}}
	content := map[string]map[string][]byte{}
	for name, ca := range map[string]*certs.Certificate{"dev-cakey-client": client, "dev-cakey-kubeconfig-requests": requests} {
		c, err := tlsContent(ca)
		if err != nil {
			t.Fatal(err)
		}
		request{uid: o.UID, distrust: stamp}.into(c)
		content[name] = c
	}
	for _, rot := range []struct {
		credential lodiav1alpha1.RotationCredential
		old        *certs.Certificate
		stage      func(*tenant, *lodiav1alpha1.CredentialRotation, rotated) rotationStatus
	}{
		{lodiav1alpha1.RotationCredentialClientCA, newCA("client-ca@1"), (*tenant).stageOf},
		{lodiav1alpha1.RotationCredentialKubeconfigRequestCA, newCA("kubeconfig-requests-ca@1"), (*tenant).requestStageOf},
	} {
		for _, c := range []struct {
			name     string
			addons   *lodiav1alpha1.AddonsStatus
			keepsOld bool
			reason   string
		}{
			{"without a report", nil, false, lodiav1alpha1.ReasonCompleting},
			{"without a stamp in the report", &lodiav1alpha1.AddonsStatus{Rendered: lodiav1alpha1.Rendered{Version: "v1.38.0"}}, false, lodiav1alpha1.ReasonCompleting},
			{"with the report of an earlier stamp", trustLostAt(stamp.Add(-time.Second)), false, lodiav1alpha1.ReasonCompleting},
			{"with the report of a later stamp", trustLostAt(stamp.Add(time.Second)), false, lodiav1alpha1.ReasonCompleting},
			{"with the report and the old CA in the bundle", trustLostAt(stamp), true, lodiav1alpha1.ReasonCompleting},
			{"with the report", trustLostAt(stamp), false, lodiav1alpha1.ReasonCompleted},
		} {
			t.Run(string(rot.credential)+" "+c.name, func(t *testing.T) {
				trusted := []*x509.Certificate{client.Cert, requests.Cert}
				if c.keepsOld {
					trusted = append(trusted, rot.old.Cert)
				}
				pem, err := certs.Bundle(trusted...)
				if err != nil {
					t.Fatal(err)
				}
				cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev"}}
				cp.Status.Addons = c.addons
				tn := newTenant(cp, now)
				tn.cas[clientCA] = client
				tn.existing["dev-client-ca"] = &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca", Annotations: map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339)}},
					Data:       map[string][]byte{lodiav1alpha1.CACertKey: pem},
				}
				for name, data := range content {
					tn.existing[name] = &corev1.Secret{Data: data}
				}
				status := rot.stage(tn, o, tn.rotated(&rotation{credential: rot.credential}))
				if status.ready.Reason != c.reason {
					t.Errorf("the rotation reads %s: %s, want %s", status.ready.Reason, status.ready.Message, c.reason)
				}
				if done := c.reason == lodiav1alpha1.ReasonCompleted; (status.completion != nil) != done || done && !status.completion.Time.Equal(now) {
					t.Errorf("completionTime is %v at %s", status.completion, now)
				}
				if waits := c.reason == lodiav1alpha1.ReasonCompleting && !c.keepsOld; strings.HasSuffix(status.ready.Message, "; the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more; if that takes long, APIServerReady, AccessReady and Reachable of ControlPlane dev say why") != waits {
					t.Errorf("the rotation says %q, want what it waits for: %t", status.ready.Message, waits)
				}
			})
		}
	}
}

func trustLostAt(stamp time.Time) *lodiav1alpha1.AddonsStatus {
	return &lodiav1alpha1.AddonsStatus{ClientTrustReductionTime: &metav1.Time{Time: stamp}}
}

func TestTheLineOfARotationsConditionNamesTheRotation(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	o := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "rotate", UID: "rotation-uid"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(o).WithStatusSubresource(o).Build()
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(o), o); err != nil {
		t.Fatal(err)
	}
	r := &Part{Client: c, Clock: clock.RealClock{}, Events: events.NewFakeRecorder(1)}
	var lines []string
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
	if err := r.applyRotation(ctx, o, waiting(lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane dev in this namespace", o)); err != nil {
		t.Fatal(err)
	}
	if want := []string{`"level"=0 "msg"="condition changed" "credentialRotation"={"name"="rotate" "namespace"="team-a"} "type"="Ready" "status"="False" "reason"="ControlPlaneNotFound" "message"="no ControlPlane dev in this namespace"`}; !slices.Equal(lines, want) {
		t.Errorf("the write logged %q, want %q", lines, want)
	}
}

func TestAStagedClientCAIsUsedOnlyBeforeItsEndAndWithASignerOfItsOwn(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	newCA := func(name string) *certs.Certificate {
		ca, err := certs.NewCA(name, now, 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return ca
	}
	issue := func(ca *certs.Certificate, isCA bool) *certs.Certificate {
		c, err := ca.Issue(certs.Profile{CommonName: "kubelet-signer@2", CA: isCA}, now, 48*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	ca, other := newCA("client-ca@2"), newCA("client-ca@3")
	signer := issue(ca, true)
	unlimited, err := ca.Certify(other.Cert, ca.Cert.NotAfter)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		signer *certs.Certificate
		at     time.Time
		usable bool
	}{
		{"its own signer", signer, now, true},
		{"its own signer, a second before the CA's end", signer, ca.Cert.NotAfter.Add(-time.Second), true},
		{"its own signer, at the CA's end", signer, ca.Cert.NotAfter, false},
		{"its own signer, a day past the CA's end", signer, ca.Cert.NotAfter.Add(24 * time.Hour), false},
		{"a certificate that is no CA", issue(ca, false), now, false},
		{"a CA that may sign further CAs", &certs.Certificate{Cert: unlimited, Key: other.Key}, now, false},
		{"a signer of another CA", issue(other, true), now, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			content, err := tlsContent(ca)
			if err != nil {
				t.Fatal(err)
			}
			if content[signerCertKey], err = certs.CertPEM(c.signer.Cert); err != nil {
				t.Fatal(err)
			}
			if content[signerKeyKey], err = certs.KeyPEM(c.signer.Key); err != nil {
				t.Fatal(err)
			}
			staged, stagedSigner := newTenant(&lodiav1alpha1.ControlPlane{}, c.at).readStaged(&corev1.Secret{Data: content})
			if (staged != nil) != c.usable || (stagedSigner != nil) != c.usable {
				t.Errorf("the staged client CA is taken for usable: %t, its signer: %t, want %t", staged != nil, stagedSigner != nil, c.usable)
			}
		})
	}
}
