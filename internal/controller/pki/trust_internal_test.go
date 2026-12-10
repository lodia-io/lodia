// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

func TestACheckOfTheConfigMapDecidesAccessReadyOnlyOnAnAnswer(t *testing.T) {
	stamp := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	const bound = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"
	const refused = "ConfigMap kube-system/extension-apiserver-authentication is refused by the tenant's API server; the reason is in Lodia's log"
	kept := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: bound + "; " + refused, ObservedGeneration: 1}
	status := func(code int, reason metav1.StatusReason) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason, Message: "the test says so"})
		}
	}
	unanswered := func(w http.ResponseWriter) {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	ca, err := certs.NewCA("client-ca@1", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := certs.Bundle(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	holding := func(file string) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "ConfigMap", "apiVersion": "v1", "metadata": map[string]string{"name": "extension-apiserver-authentication", "namespace": "kube-system"}, "data": map[string]string{"client-ca-file": file}})
		}
	}
	another := holding("")
	refusedNow := metav1.Condition{Type: kept.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: bound + "; " + refused}
	boundNow := metav1.Condition{Type: kept.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: bound}
	for _, c := range []struct {
		name        string
		read, patch func(http.ResponseWriter)
		want        metav1.Condition
		fails       bool
	}{
		{"the read without an answer", unanswered, nil, kept, true},
		{"the read refused", status(http.StatusForbidden, metav1.StatusReasonForbidden), nil, refusedNow, true},
		{"the ConfigMap missing", status(http.StatusNotFound, metav1.StatusReasonNotFound), nil, boundNow, false},
		{"the write without an answer", another, unanswered, kept, true},
		{"the write refused", another, status(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid), refusedNow, true},
		{"the write made", another, holding(string(pem)), boundNow, false},
		{"the ConfigMap holding the bundle", holding(string(pem)), nil, boundNow, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var written []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/clusterrolebindings/"):
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{}`))
				case r.Method == http.MethodGet:
					c.read(w)
				case r.Method == http.MethodPatch && c.patch != nil:
					var patch struct {
						Data map[string]string `json:"data"`
					}
					if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
						t.Error(err)
					}
					written = append(written, patch.Data["client-ca-file"])
					c.patch(w)
				default:
					t.Errorf("the check sent %s %s", r.Method, r.URL.Path)
					unanswered(w)
				}
			}))
			t.Cleanup(server.Close)
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{kept, {Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 2}}
			cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.APIServerStatus{ClientTrustReductionTime: &metav1.Time{Time: stamp}}}
			bundle := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339)}},
				Data:       map[string][]byte{lodiav1alpha1.CACertKey: append(slices.Clone(pem), key...)},
			}
			tn := &tenant{cp: cp, now: stamp.Add(time.Hour), writeErr: errors.New("an earlier write failed"), existing: map[string]*corev1.Secret{
				lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name): {Data: map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfigFor(t, server.URL)}},
				lodiav1alpha1.ClientCASecret.Name(cp.Name):        bundle,
			}}
			got, err := (&Reconciler{SignerPropagation: 5 * time.Minute}).access(t.Context(), tn)
			if (err != nil) != c.fails {
				t.Errorf("the pass returned %v", err)
			}
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
			for _, file := range written {
				if file != string(pem) {
					t.Errorf("the check wrote %q into client-ca-file, want the bundle's certificates alone, %q", file, pem)
				}
			}
		})
	}
}
