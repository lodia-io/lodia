// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/cert"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

const (
	clientCAFile     = "client-ca-file"
	frontProxyCAFile = "requestheader-client-ca-file"

	allBound     = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"
	fileRefused  = "ConfigMap kube-system/extension-apiserver-authentication is refused by the tenant's API server: the test says so"
	bindingFails = "the tenant has not confirmed the bindings since its API server became ready: ClusterRoleBinding lodia:operator: the connection was closed"
)

func accessReady(status metav1.ConditionStatus, reason, message string, generation int64) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: status, Reason: reason, Message: message, ObservedGeneration: generation}
}

func accessAfter(cp *lodiav1alpha1.ControlPlane, found *metav1.Condition) metav1.Condition {
	return ptr.Deref(found, previous(cp, lodiav1alpha1.ConditionAccessReady))
}

func unanswered(w http.ResponseWriter, _ *http.Request) {
	if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
		_ = conn.Close()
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
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason, Message: "the test says so"})
	}
}

func answerFile(file string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"kind": "ConfigMap", "apiVersion": "v1", "metadata": map[string]string{"name": "extension-apiserver-authentication", "namespace": "kube-system"}, "data": map[string]string{clientCAFile: file, frontProxyCAFile: frontProxyFile()}})
	}
}

var frontProxyFile = sync.OnceValue(func() string {
	ca, err := certs.NewCA("front-proxy-ca@1", time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), 240*time.Hour)
	if err != nil {
		panic(err)
	}
	encoded, err := cert.EncodeCertificates(ca.Cert)
	if err != nil {
		panic(err)
	}
	return string(encoded)
})

func refusingKubeletAPIAdmins(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins") && r.Method == http.MethodPatch {
		answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid)(w, r)
		return
	}
	answerEmpty(w, r)
}

func refusingMissingKubeletAPIAdmins(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins") && r.Method == http.MethodGet {
		answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound)(w, r)
		return
	}
	refusingKubeletAPIAdmins(w, r)
}

type standInFile struct {
	tenantAPI
	mu      sync.Mutex
	asked   int
	written []map[string]string
}

func (s *standInFile) sent() (int, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var files []string
	for _, data := range s.written {
		file, ok := data[clientCAFile]
		if !ok || len(data) != 1 {
			file = fmt.Sprint(data)
		}
		files = append(files, file)
	}
	return s.asked, files
}

func standInWithFile(t *testing.T, binding, read, patch http.HandlerFunc) *standInFile {
	t.Helper()
	s := &standInFile{}
	s.tenantAPI = standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/clusterrolebindings/") {
			binding(w, r)
			return
		}
		s.mu.Lock()
		s.asked++
		s.mu.Unlock()
		switch {
		case r.Method == http.MethodGet && read != nil:
			read(w, r)
		case r.Method == http.MethodPatch && patch != nil && r.Header.Get("Content-Type") == "application/merge-patch+json" && r.URL.Query().Get("fieldManager") == "lodia/tenant":
			var body struct {
				Data map[string]string `json:"data"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("the look wrote what cannot be read: %v", err)
			}
			s.mu.Lock()
			s.written = append(s.written, body.Data)
			s.mu.Unlock()
			patch(w, r)
		default:
			t.Errorf("the look sent %s %s", r.Method, r.URL)
			unanswered(w, r)
		}
	}))
	return s
}

func newTestCA(t *testing.T, name string, at time.Time, lifetime time.Duration) *certs.Certificate {
	t.Helper()
	ca, err := certs.NewCA(name, at, lifetime)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func pemOf(t *testing.T, list ...*x509.Certificate) string {
	t.Helper()
	encoded, err := cert.EncodeCertificates(list...)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func ownBundle(cp *lodiav1alpha1.ControlPlane, stamp time.Time, data string) *corev1.Secret {
	return ownBundleOf(lodiav1alpha1.ClientCASecret, cp, stamp, data)
}

func ownBundleOf(s lodiav1alpha1.Secret, cp *lodiav1alpha1.ControlPlane, stamp time.Time, data string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cp.Namespace, Name: s.Name(cp.Name),
			Annotations:     map[string]string{lodiav1alpha1.RestartTimeAnnotation: stamp.Format(time.RFC3339)},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: cp.UID, Controller: new(true)}},
		},
		Data: map[string][]byte{lodiav1alpha1.CACertKey: []byte(data)},
	}
}

func rolledFor(stamp time.Time, kept ...metav1.Condition) *lodiav1alpha1.ControlPlane {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: "a7", Generation: 2}}
	cp.Status.Conditions = kept
	cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.ComponentStatus{RestartTime: &metav1.Time{Time: stamp}}}
	return cp
}

func secretsHolding(clientBundle *corev1.Secret) client.Client {
	early := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	return bothBundles(clientBundle, ownBundleOf(lodiav1alpha1.FrontProxyCASecret, rolledFor(early), early, frontProxyFile()))
}

func bothBundles(objects ...*corev1.Secret) client.Client {
	builder := fake.NewClientBuilder()
	for _, o := range objects {
		if o != nil {
			builder = builder.WithObjects(o.DeepCopy())
		}
	}
	return builder.Build()
}

func looker(at time.Time, copies, live client.Reader) *Reconciler {
	return &Reconciler{Secrets: copies, Reader: live, Clock: clocktesting.NewFakePassiveClock(at), SignerPropagation: 5 * time.Minute, ApplyPeriod: time.Hour}
}

func trustIn(t *testing.T, r *Reconciler, cp *lodiav1alpha1.ControlPlane) *trust {
	t.Helper()
	found, err := r.trust(t.Context(), cp)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func TestTheLookDecidesAccessReadyOnlyOnAnAnswer(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	kept := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+fileRefused, 1)
	binding := accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, bindingFails, 2)
	refusedNow := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+fileRefused, 2)
	boundNow := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 2)
	ca := newTestCA(t, "client-ca@1", stamp, 24*time.Hour)
	key, err := certs.KeyPEM(ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	file := pemOf(t, ca.Cert)
	for _, c := range []struct {
		name            string
		kept            []metav1.Condition
		read, patch     http.HandlerFunc
		want            metav1.Condition
		fails, reported bool
		after           time.Duration
	}{
		{"the read without an answer", []metav1.Condition{kept}, unanswered, nil, kept, true, false, 0},
		{"the read without an answer over a False AccessReady", []metav1.Condition{binding}, unanswered, nil, boundNow, true, false, 0},
		{"the read without an answer and no AccessReady", nil, unanswered, nil, boundNow, true, false, 0},
		{"the read refused", []metav1.Condition{kept}, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden), nil, refusedNow, false, false, 0},
		{"the ConfigMap missing", []metav1.Condition{kept}, answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound), nil, boundNow, false, false, time.Hour},
		{"the ConfigMap gone before the write", []metav1.Condition{kept}, answerFile(""), answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound), boundNow, false, false, time.Hour},
		{"the write without an answer", []metav1.Condition{kept}, answerFile(""), unanswered, kept, true, false, 0},
		{"the write without an answer over a False AccessReady", []metav1.Condition{binding}, answerFile(""), unanswered, boundNow, true, false, 0},
		{"the write without an answer and no AccessReady", nil, answerFile(""), unanswered, boundNow, true, false, 0},
		{"the write refused", []metav1.Condition{kept}, answerFile(""), answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid), refusedNow, false, false, 0},
		{"the write made", []metav1.Condition{kept}, answerFile(""), answerFile(file), boundNow, false, true, 0},
		{"the ConfigMap holding the bundle", []metav1.Condition{kept}, answerFile(file), nil, boundNow, false, true, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standInWithFile(t, answerEmpty, c.read, c.patch)
			cp := rolledFor(stamp, c.kept...)
			secrets := secretsHolding(ownBundle(cp, stamp, file+string(key)))
			r := looker(stamp.Add(time.Hour), secrets, secrets)
			found, look, refused, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
			if (err != nil) != c.fails {
				t.Errorf("the pass returned %v", err)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
			if wants := equality.Semantic.DeepEqual(c.want, refusedNow); (len(refused) == 1) != wants {
				t.Errorf("the pass returned the refusals %v, want one: %t", joined(refused), wants)
			}
			if (look.stamp != nil) != c.reported || c.reported && !look.stamp.Time.Equal(stamp) || look.after != c.after {
				t.Errorf("the look reports the stamp %v and comes back after %s, want a report: %t, and %s", look.stamp, look.after, c.reported, c.after)
			}
			if _, written := api.sent(); slices.ContainsFunc(written, func(f string) bool { return f != file }) {
				t.Errorf("the look wrote %q into client-ca-file, want the bundle's certificates alone, %q", written, file)
			}
		})
	}
}

func TestWhileTheLookWaitsTheBindingsAloneDecideAccessReady(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	reported := stamp.Add(-time.Hour)
	want := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 2)
	file := pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert)
	for _, c := range []struct {
		name string
		kept metav1.Condition
	}{
		{"a refused look", accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+fileRefused, 1)},
		{"a bound tenant", accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 1)},
		{"a binding refused and missing", accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, "ClusterRoleBinding lodia:operator is refused by the tenant's API server: the test says so", 1)},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standInWithFile(t, answerEmpty, answerFile(""), answerFile(file))
			asked := 0
			for _, pass := range []struct {
				name        string
				report, now time.Time
				asks        bool
				after       time.Duration
			}{
				{"the report behind the stamp, within five minutes of it", reported, stamp.Add(time.Minute), false, 4 * time.Minute},
				{"the report behind the stamp", reported, stamp.Add(time.Hour), false, 0},
				{"within five minutes of the stamp", stamp, stamp.Add(time.Minute), false, 4 * time.Minute},
				{"a stamp ahead of the clock", stamp, stamp.Add(-time.Hour), false, 65 * time.Minute},
				{"the look made", stamp, stamp.Add(time.Hour), true, 0},
			} {
				cp := rolledFor(pass.report, c.kept)
				secrets := secretsHolding(ownBundle(cp, stamp, file))
				r := looker(pass.now, secrets, secrets)
				found, look, refused, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
				if err != nil || len(refused) != 0 {
					t.Errorf("%s: the pass returned %v, %v", pass.name, joined(refused), err)
				}
				if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, want) {
					t.Errorf("%s: AccessReady is %+v, want %+v", pass.name, got, want)
				}
				if look.after != pass.after || (look.stamp != nil) != pass.asks {
					t.Errorf("%s: the pass reports %v and comes back after %s, want a report: %t, and %s", pass.name, look.stamp, look.after, pass.asks, pass.after)
				}
				now, _ := api.sent()
				if (now > asked) != pass.asks {
					t.Errorf("%s: the pass asked the tenant's ConfigMap %d times", pass.name, now-asked)
				}
				asked = now
			}
		})
	}
}

func TestABundleThatCannotBeUsedStopsTheLookAlone(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	refused := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+fileRefused, 1)
	want := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 2)
	cp := rolledFor(stamp, refused)
	good := ownBundle(cp, stamp, pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert))
	for _, c := range []struct {
		name   string
		bundle func(*corev1.Secret) *corev1.Secret
	}{
		{"gone", func(*corev1.Secret) *corev1.Secret { return nil }},
		{"without a stamp", func(s *corev1.Secret) *corev1.Secret {
			s.Annotations = nil
			return s
		}},
		{"without a certificate", func(s *corev1.Secret) *corev1.Secret {
			s.Data[lodiav1alpha1.CACertKey] = nil
			return s
		}},
		{"with a certificate that does not parse", func(s *corev1.Secret) *corev1.Secret {
			s.Data[lodiav1alpha1.CACertKey] = append(s.Data[lodiav1alpha1.CACertKey], "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"...)
			return s
		}},
		{"of another owner", func(s *corev1.Secret) *corev1.Secret {
			s.OwnerReferences[0].UID = "b8"
			return s
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standInWithFile(t, answerEmpty, nil, nil)
			unusable := secretsHolding(c.bundle(good.DeepCopy()))
			r := looker(stamp.Add(time.Hour), unusable, unusable)
			found, look, refusals, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
			if err != nil || len(refusals) != 0 || look != (trustLook{}) {
				t.Errorf("the pass returned %+v, %v, %v, want no look", look, joined(refusals), err)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, want) {
				t.Errorf("AccessReady is %+v, want %+v", got, want)
			}
			r = looker(stamp.Add(time.Hour), unusable, secretsHolding(good))
			if c.name != "gone" && trustIn(t, r, cp) == nil {
				t.Error("a copy that cannot be used stopped the look, though the live bundle can be")
			}
		})
	}
}

func TestACopyOfTheBundleFromBeforeALossReportsItsOwnStamp(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	reduced := stamp.Add(24 * time.Hour)
	cp := rolledFor(reduced)
	old, next := newTestCA(t, "client-ca@1", stamp, 240*time.Hour), newTestCA(t, "client-ca@2", stamp, 240*time.Hour)
	before, after := pemOf(t, old.Cert, next.Cert), pemOf(t, next.Cert)
	api := standInWithFile(t, answerEmpty, answerFile(before), answerFile(after))
	live := secretsHolding(ownBundle(cp, reduced, after))
	for _, c := range []struct {
		name    string
		copies  client.Reader
		stamp   time.Time
		written []string
	}{
		{"a copy from before the loss", secretsHolding(ownBundle(cp, stamp, before)), stamp, nil},
		{"the copy of the bundle", live, reduced, []string{after}},
	} {
		r := looker(reduced.Add(time.Hour), c.copies, live)
		_, look, _, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
		if err != nil {
			t.Fatal(err)
		}
		if look.stamp == nil || !look.stamp.Time.Equal(c.stamp) {
			t.Errorf("with %s the pass reports %v, want %s", c.name, look.stamp, c.stamp)
		}
		if _, written := api.sent(); !slices.Equal(written, c.written) {
			t.Errorf("with %s client-ca-file was written as %q, want %q", c.name, written, c.written)
		}
	}
}

func TestAnExpiredCertificateIsNeitherPutBackNorAReasonToWrite(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	ca := newTestCA(t, "client-ca@2", stamp, 24*time.Hour)
	expired := newTestCA(t, "kubelet-signer@1", stamp.Add(-48*time.Hour), time.Hour)
	stranger := newTestCA(t, "client-ca@1", stamp, 24*time.Hour)
	valid := pemOf(t, ca.Cert)
	for _, c := range []struct {
		name, file string
		written    []string
	}{
		{"kube-apiserver has taken it out", valid, nil},
		{"it is still there", pemOf(t, ca.Cert, expired.Cert), nil},
		{"it is there beside a stranger", pemOf(t, ca.Cert, expired.Cert, stranger.Cert), []string{valid}},
		{"it is there alone", pemOf(t, expired.Cert), []string{valid}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standInWithFile(t, answerEmpty, answerFile(c.file), answerFile(valid))
			cp := rolledFor(stamp)
			secrets := secretsHolding(ownBundle(cp, stamp, pemOf(t, ca.Cert, expired.Cert)))
			r := looker(stamp.Add(time.Hour), secrets, secrets)
			_, look, _, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
			if err != nil || look.stamp == nil {
				t.Errorf("the pass reports %v, %v, want the stamp", look.stamp, err)
			}
			if _, written := api.sent(); !slices.Equal(written, c.written) {
				t.Errorf("client-ca-file was written as %q, want %q", written, c.written)
			}
		})
	}
}

func TestTheLookIsMadeWhileABindingIsRefused(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	const binding = "ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server: the test says so"
	file := pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert)
	forbidden := answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden)
	bound := []metav1.Condition{accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 1)}
	standing := func(generation int64) metav1.Condition {
		return accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+binding, generation)
	}
	for _, c := range []struct {
		name     string
		kept     []metav1.Condition
		bindings http.HandlerFunc
		read     http.HandlerFunc
		want     metav1.Condition
		reported bool
	}{
		{"both refused, over a False", []metav1.Condition{accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, bindingFails, 2)}, refusingKubeletAPIAdmins, forbidden,
			accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+binding+"; "+fileRefused, 2), false},
		{"both refused, over a True", bound, refusingKubeletAPIAdmins, forbidden,
			accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+binding+"; "+fileRefused, 1), false},
		{"the file holding the bundle", bound, refusingKubeletAPIAdmins, answerFile(file), standing(1), true},
		{"after a wait for the API server at an earlier generation", []metav1.Condition{accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, "waits", 1)}, refusingKubeletAPIAdmins, answerFile(file), standing(2), true},
		{"on the first pass", nil, refusingKubeletAPIAdmins, answerFile(file), standing(2), true},
		{"on the first pass, with the binding missing", nil, refusingMissingKubeletAPIAdmins, answerFile(file),
			accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, binding, 2), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standInWithFile(t, c.bindings, c.read, nil)
			cp := rolledFor(stamp, c.kept...)
			secrets := secretsHolding(ownBundle(cp, stamp, file))
			r := looker(stamp.Add(time.Hour), secrets, secrets)
			found, look, refused, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
			if err != nil || len(refused) == 0 {
				t.Errorf("the pass returned %v, %v, want the refusals", joined(refused), err)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
			if (look.stamp != nil) != c.reported {
				t.Errorf("the pass reports the stamp %v, want a report: %t", look.stamp, c.reported)
			}
		})
	}
}

func TestARefusedBindingIsNamedThoughTheLookGetsNoAnswer(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	kept := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 1)
	want := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server: the test says so", 1)
	api := standInWithFile(t, refusingKubeletAPIAdmins, unanswered, nil)
	cp := rolledFor(stamp, kept)
	secrets := secretsHolding(ownBundle(cp, stamp, pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert)))
	r := looker(stamp.Add(time.Hour), secrets, secrets)
	found, look, _, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
	if err == nil || look.stamp != nil {
		t.Errorf("the pass reports %v, %v, want an error and no stamp", look.stamp, err)
	}
	if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, want) {
		t.Errorf("AccessReady is %+v, want %+v", got, want)
	}
}

func TestBindingsWithoutAnAnswerEndTheRequestsOfTheAccess(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	var (
		mu       sync.Mutex
		bindings int
	)
	api := standInWithFile(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		bindings++
		mu.Unlock()
		unanswered(w, r)
	}, nil, nil)
	cp := rolledFor(stamp)
	secrets := secretsHolding(ownBundle(cp, stamp, pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert)))
	r := looker(stamp.Add(time.Hour), secrets, secrets)
	_, look, _, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
	if err == nil || look != (trustLook{}) {
		t.Errorf("the pass returned the look %+v and %v, want no look and an error", look, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if asked, _ := api.sent(); bindings != 1 || asked != 0 {
		t.Errorf("the pass sent %d requests for bindings and %d for client-ca-file, want one and none", bindings, asked)
	}
}

func TestTheFrontProxysCAIsHeldBesideTheClientCAs(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	clients := pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert)
	old, next := newTestCA(t, "front-proxy-ca@1", stamp, 24*time.Hour), newTestCA(t, "front-proxy-ca@2", stamp, 24*time.Hour)
	both, alone := pemOf(t, next.Cert, old.Cert), pemOf(t, next.Cert)
	file := func(clients, frontProxy string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{clientCAFile: clients, frontProxyCAFile: frontProxy}})
		}
	}
	hour := time.Hour
	for _, c := range []struct {
		name                        string
		clientStamp, proxyStamp     time.Duration
		restarted                   time.Duration
		bundle                      string
		heldClients, heldFrontProxy string
		written                     map[string]string
		reported                    time.Duration
	}{
		{"both files behind", 0, hour, hour, alone, both, both, map[string]string{clientCAFile: clients, frontProxyCAFile: alone}, hour},
		{"the front proxy's behind", 0, hour, hour, alone, clients, both, map[string]string{frontProxyCAFile: alone}, hour},
		{"the front proxy's with a new CA that has a link", 0, 0, 0, both, clients, pemOf(t, old.Cert), map[string]string{frontProxyCAFile: both}, 0},
		{"none behind, the clients' bundle the later one", hour, 0, hour, alone, clients, alone, nil, hour},
		{"an API server from before the front proxy's time", 0, hour, 0, alone, clients, both, nil, -1},
		{"an API server from before the clients' time", hour, 0, 0, alone, clients, both, nil, -1},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standInWithFile(t, answerEmpty, file(c.heldClients, c.heldFrontProxy), answerEmpty)
			cp := rolledFor(stamp.Add(c.restarted))
			secrets := bothBundles(ownBundle(cp, stamp.Add(c.clientStamp), clients), ownBundleOf(lodiav1alpha1.FrontProxyCASecret, cp, stamp.Add(c.proxyStamp), c.bundle))
			r := looker(stamp.Add(2*hour), secrets, secrets)
			_, look, refused, err := r.access(t.Context(), cp, api.tenantAPI, nil, trustIn(t, r, cp))
			if err != nil || len(refused) != 0 {
				t.Fatalf("the pass returned %v, %v", joined(refused), err)
			}
			want := []map[string]string{c.written}
			if c.written == nil {
				want = nil
			}
			if !equality.Semantic.DeepEqual(api.written, want) {
				t.Errorf("the look wrote %v, want %v", api.written, want)
			}
			if c.reported < 0 {
				if look.stamp != nil {
					t.Errorf("the look reports %s, want nothing", look.stamp)
				}
			} else if look.stamp == nil || !look.stamp.Time.Equal(stamp.Add(c.reported)) {
				t.Errorf("the look reports %v, want %s", look.stamp, stamp.Add(c.reported))
			}
		})
	}
}

func TestWithoutTheFrontProxysBundleNoFileIsWritten(t *testing.T) {
	stamp := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	cp := rolledFor(stamp)
	secrets := bothBundles(ownBundle(cp, stamp, pemOf(t, newTestCA(t, "client-ca@2", stamp, 24*time.Hour).Cert)))
	if found := trustIn(t, looker(stamp.Add(time.Hour), secrets, secrets), cp); found != nil {
		t.Errorf("the pass goes by %+v, want nothing", found)
	}
}

func TestHeldByReadsACAFileAsKubeAPIServerDoes(t *testing.T) {
	now := time.Now()
	cas := []*certs.Certificate{newTestCA(t, "client-ca@1", now, time.Hour), newTestCA(t, "kubelet-signer@1", now, time.Hour), newTestCA(t, "someone-ca@1", now, time.Hour)}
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
		{"the bundle past the size Tenant reads", bundle + strings.Repeat(" ", 1<<20), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"data": map[string]string{clientCAFile: c.file}})
			if err != nil {
				t.Fatal(err)
			}
			if got := (&caFile{name: clientCAFile, bundle: trusted, valid: trusted}).heldBy(body); got != c.want {
				t.Errorf("heldBy is %t, want %t", got, c.want)
			}
		})
	}
}
