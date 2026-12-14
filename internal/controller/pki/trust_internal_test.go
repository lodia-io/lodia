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
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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
	if _, owed, _ := tn.trustOwed(bundle); !owed {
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
	binding := metav1.Condition{Type: kept.Type, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding, Message: "the tenant has not confirmed the bindings since its API server became ready; the error is in the log", ObservedGeneration: 2}
	refusedNow := metav1.Condition{Type: kept.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: bound + "; " + refused}
	boundNow := metav1.Condition{Type: kept.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: bound}
	for _, c := range []struct {
		name        string
		kept        []metav1.Condition
		read, patch func(http.ResponseWriter)
		want        metav1.Condition
		fails       bool
		published   int
	}{
		{"the read without an answer", []metav1.Condition{kept}, unanswered, nil, kept, true, 0},
		{"the read without an answer over a False AccessReady", []metav1.Condition{binding}, unanswered, nil, boundNow, true, 0},
		{"the read without an answer and no AccessReady", nil, unanswered, nil, boundNow, true, 0},
		{"the read refused", []metav1.Condition{kept}, status(http.StatusForbidden, metav1.StatusReasonForbidden), nil, refusedNow, true, 0},
		{"the ConfigMap missing", []metav1.Condition{kept}, status(http.StatusNotFound, metav1.StatusReasonNotFound), nil, boundNow, false, 0},
		{"the write without an answer", []metav1.Condition{kept}, another, unanswered, kept, true, 0},
		{"the write without an answer over a False AccessReady", []metav1.Condition{binding}, another, unanswered, boundNow, true, 0},
		{"the write without an answer and no AccessReady", nil, another, unanswered, boundNow, true, 0},
		{"the write refused", []metav1.Condition{kept}, another, status(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid), refusedNow, true, 0},
		{"the write made", []metav1.Condition{kept}, another, holding(string(pem)), boundNow, false, 1},
		{"the ConfigMap holding the bundle", []metav1.Condition{kept}, holding(string(pem)), nil, boundNow, false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			var (
				mu      sync.Mutex
				written []string
			)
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
					mu.Lock()
					written = append(written, patch.Data["client-ca-file"])
					mu.Unlock()
					c.patch(w)
				default:
					t.Errorf("the check sent %s %s", r.Method, r.URL.Path)
					unanswered(w)
				}
			}))
			t.Cleanup(server.Close)
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = append(slices.Clone(c.kept), metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 2})
			cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.APIServerStatus{ClientTrustReductionTime: &metav1.Time{Time: stamp}}}
			bundle := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339)}},
				Data:       map[string][]byte{lodiav1alpha1.CACertKey: append(slices.Clone(pem), key...)},
			}
			tn := &tenant{cp: cp, now: stamp.Add(time.Hour), existing: map[string]*corev1.Secret{
				lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name): {Data: map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfigFor(t, server.URL)}},
				lodiav1alpha1.ClientCASecret.Name(cp.Name):        bundle,
			}}
			published := 0
			applies := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				published++
				return nil
			}})
			got, err := (&Reconciler{Client: applies, SignerPropagation: 5 * time.Minute}).access(t.Context(), tn)
			if (err != nil) != c.fails {
				t.Errorf("the pass returned %v", err)
			}
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
			if published != c.published {
				t.Errorf("the pass applied the bundle %d times, want %d", published, c.published)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, file := range written {
				if file != string(pem) {
					t.Errorf("the check wrote %q into client-ca-file, want the bundle's certificates alone, %q", file, pem)
				}
			}
		})
	}
}

func TestARefusedCheckStaysRefusedWhileALaterStampWaits(t *testing.T) {
	reported := time.Now().Add(-3 * time.Hour).UTC().Truncate(time.Second)
	stamp := reported.Add(time.Hour)
	const bound = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"
	refused := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: bound + "; ConfigMap kube-system/extension-apiserver-authentication is refused by the tenant's API server; the reason is in Lodia's log"}
	boundNow := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: bound}
	ca, err := certs.NewCA("client-ca@2", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := certs.Bundle(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	holding := func(w http.ResponseWriter, file string) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"kind": "ConfigMap", "apiVersion": "v1", "metadata": map[string]string{"name": "extension-apiserver-authentication", "namespace": "kube-system"}, "data": map[string]string{"client-ca-file": file}})
	}
	for _, c := range []struct {
		name          string
		kept, waiting metav1.Condition
	}{
		{"a refused check", refused, refused},
		{"a bound tenant", boundNow, boundNow},
		{"a binding refused and missing", metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "ClusterRoleBinding lodia:operator is refused by the tenant's API server; the reason is in Lodia's log"}, boundNow},
	} {
		t.Run(c.name, func(t *testing.T) {
			var (
				mu    sync.Mutex
				asked int
			)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/clusterrolebindings/") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{}`))
					return
				}
				mu.Lock()
				asked++
				mu.Unlock()
				switch r.Method {
				case http.MethodGet:
					holding(w, "")
				case http.MethodPatch:
					holding(w, string(pem))
				default:
					t.Errorf("the check sent %s %s", r.Method, r.URL.Path)
				}
			}))
			t.Cleanup(server.Close)
			kept := c.kept
			kept.ObservedGeneration = 1
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{kept, {Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 2}}
			bundle := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
					lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339),
					lodiav1alpha1.ClientTrustPublishedTimeAnnotation: reported.Format(time.RFC3339),
				}},
				Data: map[string][]byte{lodiav1alpha1.CACertKey: pem},
			}
			applies := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				return nil
			}})
			r := &Reconciler{Client: applies, SignerPropagation: 5 * time.Minute}
			for _, pass := range []struct {
				name        string
				report, now time.Time
				want        metav1.Condition
				asks        bool
			}{
				{"the report behind the stamp", reported, stamp.Add(time.Minute), c.waiting, false},
				{"five minutes not passed since the stamp", stamp, stamp.Add(time.Minute), c.waiting, false},
				{"the check made", stamp, stamp.Add(time.Hour), boundNow, true},
			} {
				cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.APIServerStatus{ClientTrustReductionTime: &metav1.Time{Time: pass.report}}}
				tn := &tenant{cp: cp, now: pass.now, existing: map[string]*corev1.Secret{
					lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name): {Data: map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfigFor(t, server.URL)}},
					lodiav1alpha1.ClientCASecret.Name(cp.Name):        bundle,
				}}
				mu.Lock()
				asked = 0
				mu.Unlock()
				got, err := r.access(t.Context(), tn)
				if err != nil {
					t.Errorf("%s: the pass returned %v", pass.name, err)
				}
				if !equality.Semantic.DeepEqual(got, pass.want) {
					t.Errorf("%s: AccessReady is %+v, want %+v", pass.name, got, pass.want)
				}
				mu.Lock()
				if (asked > 0) != pass.asks {
					t.Errorf("%s: the pass asked the tenant's ConfigMap %d times", pass.name, asked)
				}
				mu.Unlock()
				got.ObservedGeneration = cp.Generation
				meta.SetStatusCondition(&cp.Status.Conditions, got)
			}
		})
	}
}

func TestARefusedCheckStaysRefusedWhileALaterRestoreWaitsForItsRoll(t *testing.T) {
	stamp := time.Now().Add(-6 * time.Hour).UTC().Truncate(time.Second)
	published := stamp.Add(time.Hour)
	first, second := published.Add(time.Hour), published.Add(2*time.Hour)
	const bound = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"
	refused := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: bound + "; ConfigMap kube-system/extension-apiserver-authentication is refused by the tenant's API server; the reason is in Lodia's log"}
	bindingRefused := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: bound + "; ClusterRoleBinding lodia:cluster-admins is refused by the tenant's API server; the reason is in Lodia's log"}
	boundNow := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: bound}
	ca, err := certs.NewCA("client-ca@2", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := certs.Bundle(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	holding := func(w http.ResponseWriter, file string) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"kind": "ConfigMap", "apiVersion": "v1", "metadata": map[string]string{"name": "extension-apiserver-authentication", "namespace": "kube-system"}, "data": map[string]string{"client-ca-file": file}})
	}
	type step struct {
		name                 string
		restore, rolled, now time.Time
		refuses              bool
		want                 metav1.Condition
		asks                 bool
	}
	for _, c := range []struct {
		name      string
		kept      metav1.Condition
		published time.Time
		passes    []step
	}{
		{"a refused check", boundNow, published, []step{
			{"the first restore's check refused", first, first, first.Add(10 * time.Minute), true, refused, true},
			{"a second restore not rolled for", second, first, second.Add(10 * time.Minute), true, refused, false},
			{"the second restore's check made", second, second, second.Add(20 * time.Minute), false, boundNow, true},
		}},
		{"a bound tenant", boundNow, published, []step{
			{"the first restore's check made", first, first, first.Add(10 * time.Minute), false, boundNow, true},
			{"a second restore not rolled for", second, first, second.Add(10 * time.Minute), false, boundNow, false},
			{"the second restore's check made", second, second, second.Add(20 * time.Minute), false, boundNow, true},
		}},
		{"a binding's refusal over a check made since the second restore", bindingRefused, second.Add(time.Minute), []step{
			{"a second restore not rolled for", second, first, second.Add(10 * time.Minute), false, boundNow, false},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var (
				mu       sync.Mutex
				asked    int
				refusing bool
			)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/clusterrolebindings/") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{}`))
					return
				}
				mu.Lock()
				asked++
				refuses := refusing
				mu.Unlock()
				switch {
				case r.Method == http.MethodGet:
					holding(w, "")
				case r.Method == http.MethodPatch && refuses:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnprocessableEntity)
					_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: http.StatusUnprocessableEntity, Reason: metav1.StatusReasonInvalid, Message: "the test says so"})
				case r.Method == http.MethodPatch:
					holding(w, string(pem))
				default:
					t.Errorf("the check sent %s %s", r.Method, r.URL.Path)
				}
			}))
			t.Cleanup(server.Close)
			kept := c.kept
			kept.ObservedGeneration = 1
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{kept, {Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 2}}
			bundle := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
					lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339),
					lodiav1alpha1.ClientTrustPublishedTimeAnnotation: c.published.Format(time.RFC3339),
				}},
				Data: map[string][]byte{lodiav1alpha1.CACertKey: pem},
			}
			applies := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				return nil
			}})
			r := &Reconciler{Client: applies, SignerPropagation: 5 * time.Minute}
			for _, pass := range c.passes {
				cp.Status.MemberRestore = lodiav1alpha1.MemberRestoreStatus{DetectionTime: metav1.Time{Time: pass.restore}}
				cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.APIServerStatus{
					ClientTrustReductionTime:   &metav1.Time{Time: stamp},
					MemberRestoreDetectionTime: &metav1.Time{Time: pass.rolled},
				}}
				tn := &tenant{cp: cp, now: pass.now, existing: map[string]*corev1.Secret{
					lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name): {Data: map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfigFor(t, server.URL)}},
					lodiav1alpha1.ClientCASecret.Name(cp.Name):        bundle,
				}}
				mu.Lock()
				asked, refusing = 0, pass.refuses
				mu.Unlock()
				got, err := r.access(t.Context(), tn)
				if (err != nil) != (pass.asks && pass.refuses) {
					t.Errorf("%s: the pass returned %v", pass.name, err)
				}
				if !equality.Semantic.DeepEqual(got, pass.want) {
					t.Errorf("%s: AccessReady is %+v, want %+v", pass.name, got, pass.want)
				}
				mu.Lock()
				if (asked > 0) != pass.asks {
					t.Errorf("%s: the pass asked the tenant's ConfigMap %d times", pass.name, asked)
				}
				mu.Unlock()
				got.ObservedGeneration = cp.Generation
				meta.SetStatusCondition(&cp.Status.Conditions, got)
			}
		})
	}
}

const allBound = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"

func stubTenant(t *testing.T, binding, configMap http.HandlerFunc) (string, func() int) {
	var mu sync.Mutex
	asked := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/clusterrolebindings/") {
			binding(w, r)
			return
		}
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

func answerEmpty(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{}`))
}

func answerStatus(code int, reason metav1.StatusReason) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason, Message: "refused"})
	}
}

func refusingKubeletAPIAdmins(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins") {
		answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid)(w, r)
		return
	}
	answerEmpty(w, r)
}

func tenantWith(t *testing.T, url string, kept metav1.Condition, bundle *corev1.Secret, stamp time.Time) *tenant {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 1}}
	cp.Status.Conditions = []metav1.Condition{kept, {Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, ObservedGeneration: 1}}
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

func stampedBundle(t *testing.T, stamp time.Time) *corev1.Secret {
	ca, err := certs.NewCA("client-ca@2", stamp, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := certs.Bundle(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: stamp.Format(time.RFC3339)}},
		Data:       map[string][]byte{lodiav1alpha1.CACertKey: encoded},
	}
}

func TestARefusedCheckEndsInBoundWhereTheBundleOwesOrAllowsNone(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	refused := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, ObservedGeneration: 1, Message: allBound + "; ConfigMap kube-system/extension-apiserver-authentication is refused by the tenant's API server; the reason is in Lodia's log"}
	want := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: allBound}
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
			url, asked := stubTenant(t, answerEmpty, answerStatus(http.StatusInternalServerError, metav1.StatusReasonInternalError))
			got, err := acceptingReconciler().access(t.Context(), tenantWith(t, url, refused, c.bundle(stampedBundle(t, stamp)), stamp))
			if err != nil {
				t.Fatal(err)
			}
			if !equality.Semantic.DeepEqual(got, want) {
				t.Errorf("AccessReady is %+v, want %+v", got, want)
			}
			if n := asked(); n != 0 {
				t.Errorf("the pass asked the tenant's ConfigMap %d times, want none", n)
			}
		})
	}
}

func TestACheckIsMadeWhileABindingIsRefused(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	binding := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding, ObservedGeneration: 1, Message: "the tenant has not confirmed the bindings"}
	url, asked := stubTenant(t, refusingKubeletAPIAdmins, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden))
	got, err := acceptingReconciler().access(t.Context(), tenantWith(t, url, binding, stampedBundle(t, stamp), stamp))
	if err == nil {
		t.Error("the pass returned no error")
	}
	if asked() == 0 {
		t.Error("the pass did not check the ConfigMap while a binding was refused")
	}
	if got.Reason != lodiav1alpha1.ReasonRefused || !strings.Contains(got.Message, "ClusterRoleBinding lodia:kubelet-api-admins ") || !strings.Contains(got.Message, "ConfigMap kube-system/extension-apiserver-authentication ") {
		t.Errorf("AccessReady is %+v, want Refused naming the binding and the ConfigMap", got)
	}
}

func TestAForbiddenOperatorIsRefusedWhileTheClientCACannotSignABootstrap(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	kept := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, ObservedGeneration: 1, Message: allBound}
	url, _ := stubTenant(t, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden), answerEmpty)
	got, err := acceptingReconciler().access(t.Context(), tenantWith(t, url, kept, nil, stamp))
	if err == nil || !strings.Contains(err.Error(), "lodia:operator is forbidden and the client CA is missing or expired") {
		t.Errorf("the pass returned %v, want an error that names the client CA", err)
	}
	if got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonRefused || !strings.Contains(got.Message, "ClusterRoleBinding lodia:operator ") {
		t.Errorf("AccessReady is %+v, want it False and Refused, naming lodia:operator", got)
	}
}

func TestABindingRefusedAndACheckWithoutAnAnswerKeepATrueAccessReady(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	kept := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, ObservedGeneration: 1, Message: allBound}
	unanswered := func(w http.ResponseWriter, _ *http.Request) {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	url, _ := stubTenant(t, refusingKubeletAPIAdmins, unanswered)
	got, err := acceptingReconciler().access(t.Context(), tenantWith(t, url, kept, stampedBundle(t, stamp), stamp))
	if err == nil {
		t.Error("the pass returned no error")
	}
	if !equality.Semantic.DeepEqual(got, kept) {
		t.Errorf("AccessReady is %+v, want it kept as %+v", got, kept)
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
