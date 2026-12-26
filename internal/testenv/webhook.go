// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const Webhook = "probe.lodia.io"

func Uncallable() Hook {
	return Hook{URL: "https://127.0.0.1:1/validate"}
}

type Hook struct {
	URL      string
	CABundle []byte
	// DryRuns counts the reviews of a dry run that Denying has denied.
	DryRuns *atomic.Int32
}

func Denying(t *testing.T, code int32) Hook {
	t.Helper()
	return DenyingWith(t, code, func() string { return "kept out by the tenant's policy" })
}

func DenyingWith(t *testing.T, code int32, words func() string) Hook {
	t.Helper()
	dryRuns := new(atomic.Int32)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		review := &admissionv1.AdmissionReview{}
		if body, err := io.ReadAll(r.Body); err != nil || json.Unmarshal(body, review) != nil || review.Request == nil {
			http.Error(w, "no review", http.StatusBadRequest)
			return
		}
		if review.Request.DryRun != nil && *review.Request.DryRun {
			dryRuns.Add(1)
		}
		review.Response = &admissionv1.AdmissionResponse{UID: review.Request.UID, Result: &metav1.Status{Code: code, Message: words()}}
		review.Request = nil
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(review)
	}))
	t.Cleanup(srv.Close)
	return Hook{URL: srv.URL + "/validate", CABundle: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), DryRuns: dryRuns}
}

func RefusingWebhook(hook Hook, rule admissionregistrationv1.RuleWithOperations, namespaces *metav1.LabelSelector, conditions ...admissionregistrationv1.MatchCondition) *admissionregistrationv1.ValidatingWebhookConfiguration {
	fail, none, timeout := admissionregistrationv1.Fail, admissionregistrationv1.SideEffectClassNone, int32(2)
	return &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "probe-"},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name:                    Webhook,
			ClientConfig:            admissionregistrationv1.WebhookClientConfig{URL: &hook.URL, CABundle: hook.CABundle},
			Rules:                   []admissionregistrationv1.RuleWithOperations{rule},
			NamespaceSelector:       namespaces,
			MatchConditions:         conditions,
			FailurePolicy:           &fail,
			SideEffects:             &none,
			AdmissionReviewVersions: []string{"v1"},
			TimeoutSeconds:          &timeout,
		}},
	}
}

// StoreWithSideEffects writes to etcd, since the API server takes None or NoneOnDryRun alone, but from a configuration that has another already
// (k8s.io/kubernetes@v1.37.3 pkg/apis/admissionregistration/validation/validation.go#L219-L228, #L728-L738).
// One that was stored before that rule keeps it.
func StoreWithSideEffects(t *testing.T, endpoint string, configuration *admissionregistrationv1.ValidatingWebhookConfiguration, sideEffects admissionregistrationv1.SideEffectClass) {
	t.Helper()
	stored := configuration.DeepCopy()
	stored.APIVersion, stored.Kind, stored.ResourceVersion = admissionregistrationv1.SchemeGroupVersion.String(), "ValidatingWebhookConfiguration", ""
	for i := range stored.Webhooks {
		stored.Webhooks[i].SideEffects = &sideEffects
	}
	data, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = etcd.Close() }()
	if _, err := etcd.Put(t.Context(), "/registry/validatingwebhookconfigurations/"+stored.Name, string(data)); err != nil {
		t.Fatal(err)
	}
}
