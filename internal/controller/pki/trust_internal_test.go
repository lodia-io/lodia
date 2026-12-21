// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/util/cert"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func TestARootDroppedBehindAPublishedTimeAheadOfTheClockOwesACheck(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 10, 0, 0, time.UTC)
	published := now.Add(10 * time.Minute).Format(time.RFC3339)
	kept, err := certs.NewCA("client-ca@2", now, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dropped, err := certs.NewCA("client-ca@1", now, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := certs.Bundle(kept.Cert, dropped.Cert)
	if err != nil {
		t.Fatal(err)
	}
	tn := &tenant{cp: &lodiav1alpha1.ControlPlane{}, now: now}
	stored := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			lodiav1alpha1.ClientTrustReductionTimeAnnotation: now.Add(-10 * time.Minute).Format(time.RFC3339),
			lodiav1alpha1.ClientTrustPublishedTimeAnnotation: published,
		}},
		Data: map[string][]byte{lodiav1alpha1.CACertKey: pem},
	}
	stamp := tn.reduction(stored, []*x509.Certificate{kept.Cert}, nil)
	bundle := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp,
		lodiav1alpha1.ClientTrustPublishedTimeAnnotation: published,
	}}}
	if _, owed := tn.trustOwed(bundle); !owed {
		t.Errorf("a root dropped at %s under the published time %s is stamped %s, which owes no check of the tenant's ConfigMap", now.Format(time.RFC3339), published, stamp)
	}
}

func TestACheckOfTheConfigMapIsRecordedOnlyOnItsSuccess(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	unanswered := func(w http.ResponseWriter, _ *http.Request) {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	holding := func(file []byte) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{clientCAFile: string(file)}})
		}
	}
	bundle := stampedBundle(t, stamp)
	trusted := slices.Clone(bundle.Data[lodiav1alpha1.CACertKey])
	key, err := certs.KeyPEM(mustNewCA(t, "client-ca@1", stamp).Key)
	if err != nil {
		t.Fatal(err)
	}
	bundle.Data[lodiav1alpha1.CACertKey] = append(slices.Clone(trusted), key...)
	for _, c := range []struct {
		name         string
		reported     time.Time
		after        time.Duration
		read, patch  http.HandlerFunc
		fails, asked bool
		published    int
	}{
		{"the report behind the stamp", stamp.Add(-time.Hour), time.Hour, nil, nil, false, false, 0},
		{"five minutes not passed since the stamp", stamp, time.Minute, nil, nil, false, false, 0},
		{"the read without an answer", stamp, time.Hour, unanswered, nil, true, true, 0},
		{"the read refused", stamp, time.Hour, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden), nil, true, true, 0},
		{"the ConfigMap missing", stamp, time.Hour, answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound), nil, false, true, 0},
		{"the write without an answer", stamp, time.Hour, holding(nil), unanswered, true, true, 0},
		{"the write refused", stamp, time.Hour, holding(nil), answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid), true, true, 0},
		{"the write made", stamp, time.Hour, holding(nil), holding(trusted), false, true, 1},
		{"the ConfigMap holding the bundle", stamp, time.Hour, holding(trusted), nil, false, true, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			url, asked := stubTenant(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && c.read != nil:
					c.read(w, r)
				case r.Method == http.MethodPatch && c.patch != nil:
					var patch struct {
						Data map[string]string `json:"data"`
					}
					if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || patch.Data[clientCAFile] != string(trusted) {
						t.Errorf("the check wrote %q into client-ca-file, want the bundle's certificates alone, %q: %v", patch.Data[clientCAFile], trusted, err)
					}
					c.patch(w, r)
				default:
					t.Errorf("the check sent %s %s", r.Method, r.URL.Path)
				}
			})
			tn := tenantWith(t, url, bundle, stamp)
			tn.now = stamp.Add(c.after)
			tn.cp.Status.Components.APIServer.ClientTrustReductionTime = &metav1.Time{Time: c.reported}
			published := 0
			r := acceptingReconciler()
			r.Client = interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				published++
				return nil
			}})
			if err := r.trust(t.Context(), tn); (err != nil) != c.fails {
				t.Errorf("the check returned %v", err)
			}
			if published != c.published || (asked() > 0) != c.asked {
				t.Errorf("the check asked the tenant's ConfigMap %d times and applied the bundle %d times, want %t and %d", asked(), published, c.asked, c.published)
			}
		})
	}
}

func stubTenant(t *testing.T, configMap http.HandlerFunc) (string, func() int) {
	var mu sync.Mutex
	asked := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked++
		mu.Unlock()
		configMap(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL, func() int {
		mu.Lock()
		defer mu.Unlock()
		return asked
	}
}

func answerStatus(code int, reason metav1.StatusReason) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason, Message: "refused"})
	}
}

func tenantWith(t *testing.T, url string, bundle *corev1.Secret, stamp time.Time) *tenant {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 1}}
	cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 1}}
	cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.APIServerStatus{ClientTrustReductionTime: &metav1.Time{Time: stamp}}}
	existing := map[string]*corev1.Secret{lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name): {Data: map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfigFor(t, url)}}}
	if bundle != nil {
		existing[lodiav1alpha1.ClientCASecret.Name(cp.Name)] = bundle
	}
	return &tenant{cp: cp, now: stamp.Add(time.Hour), existing: existing}
}

func acceptingReconciler() *Reconciler {
	applies := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
		return nil
	}})
	return &Reconciler{Client: applies, SignerPropagation: 5 * time.Minute}
}

func mustNewCA(t *testing.T, name string, at time.Time) *certs.Certificate {
	t.Helper()
	ca, err := certs.NewCA(name, at, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func stampedBundle(t *testing.T, stamp time.Time) *corev1.Secret {
	t.Helper()
	encoded, err := certs.Bundle(mustNewCA(t, "client-ca@2", stamp).Cert)
	if err != nil {
		t.Fatal(err)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339)}},
		Data:       map[string][]byte{lodiav1alpha1.CACertKey: encoded},
	}
}

func kubeconfigFor(t *testing.T, server string) []byte {
	t.Helper()
	kubeconfig, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"tenant": {Server: server}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"lodia": {}},
		Contexts:       map[string]*clientcmdapi.Context{"tenant": {Cluster: "tenant", AuthInfo: "lodia"}},
		CurrentContext: "tenant",
	})
	if err != nil {
		t.Fatal(err)
	}
	return kubeconfig
}

func TestNoCheckIsMadeWhereTheBundleOwesOrAllowsNone(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name   string
		bundle func(*corev1.Secret) *corev1.Secret
	}{
		{"a bundle gone", func(*corev1.Secret) *corev1.Secret { return nil }},
		{"a bundle without a stamp", func(s *corev1.Secret) *corev1.Secret {
			s.Annotations = nil
			return s
		}},
		{"a bundle without a certificate", func(s *corev1.Secret) *corev1.Secret {
			s.Data[lodiav1alpha1.CACertKey] = nil
			return s
		}},
		{"a bundle with a certificate that does not parse", func(s *corev1.Secret) *corev1.Secret {
			s.Data[lodiav1alpha1.CACertKey] = append(s.Data[lodiav1alpha1.CACertKey], "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"...)
			return s
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			url, asked := stubTenant(t, answerStatus(http.StatusInternalServerError, metav1.StatusReasonInternalError))
			if err := acceptingReconciler().trust(t.Context(), tenantWith(t, url, c.bundle(stampedBundle(t, stamp)), stamp)); err != nil {
				t.Fatal(err)
			}
			if n := asked(); n != 0 {
				t.Errorf("the pass asked the tenant's ConfigMap %d times, want none", n)
			}
		})
	}
}

func TestHoldsExactlyReadsClientCAFileAsKubeAPIServerDoes(t *testing.T) {
	var cas []*certs.Certificate
	for _, name := range []string{"client-ca@1", "kubelet-signer@1", "someone-ca@1"} {
		ca, err := certs.NewCA(name, time.Now(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		cas = append(cas, ca)
	}
	trusted := []*x509.Certificate{cas[0].Cert, cas[1].Cert}
	block := func(c *x509.Certificate, headers map[string]string) string {
		return string(pem.EncodeToMemory(&pem.Block{Type: cert.CertificateBlockType, Headers: headers, Bytes: c.Raw}))
	}
	bundle := block(cas[0].Cert, nil) + block(cas[1].Cert, nil)
	key, err := certs.KeyPEM(cas[2].Key)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		file string
		want bool
	}{
		{"the bundle alone", bundle, true},
		{"the bundle with a certificate twice", block(cas[1].Cert, nil) + bundle, true},
		{"the bundle and a block of another type", bundle + string(key), true},
		{"part of the bundle", block(cas[1].Cert, nil), false},
		{"a certificate of the bundle in a headered block", block(cas[0].Cert, map[string]string{"Proc-Type": "4,ENCRYPTED"}) + block(cas[1].Cert, nil), false},
		{"the bundle and another certificate", bundle + block(cas[2].Cert, nil), false},
		{"the bundle and a certificate that does not parse", bundle + "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n", false},
		{"the bundle past the size PKI reads", bundle + strings.Repeat(" ", 1<<20), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"data": map[string]string{clientCAFile: c.file}})
			if err != nil {
				t.Fatal(err)
			}
			if got := holdsExactly(body, trusted); got != c.want {
				t.Errorf("holdsExactly is %t, want %t", got, c.want)
			}
		})
	}
}
