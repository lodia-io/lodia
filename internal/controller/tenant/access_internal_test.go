// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

func TestARefusedBindingKeepsAccessReadyTrueOnlyWhileEachStands(t *testing.T) {
	t.Parallel()
	kept := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound", ObservedGeneration: 1}
	const refused = "ClusterRoleBinding lodia:operator is refused by the tenant's API server: the test says so; ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server: the test says so"
	held := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"ClusterRoleBinding","apiVersion":"rbac.authorization.k8s.io/v1","metadata":{"name":"refused"}}`))
	}
	missing := metav1.Condition{Type: kept.Type, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: refused, ObservedGeneration: 2}
	for _, c := range []struct {
		name             string
		operator, second http.HandlerFunc
		want             metav1.Condition
	}{
		{"missing", answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound), held, missing},
		{"the second missing", held, answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound), missing},
		{"every one held", held, held, metav1.Condition{Type: kept.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: kept.Message + "; " + refused, ObservedGeneration: 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				refusedOne := strings.HasSuffix(r.URL.Path, "/lodia:operator") || strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins")
				switch {
				case r.Method == http.MethodPatch && refusedOne:
					answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid)(w, r)
				case r.Method == http.MethodPatch:
					answerEmpty(w, r)
				case strings.HasSuffix(r.URL.Path, "/lodia:operator"):
					c.operator(w, r)
				default:
					c.second(w, r)
				}
			}))
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{kept}
			found, _, refusals, err := (&Reconciler{}).access(t.Context(), cp, api, nil, nil)
			if len(refusals) != 2 || err != nil {
				t.Errorf("a pass whose tenant refused two bindings returned %v, %v", joined(refusals), err)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAfterTheBootstrapTheReadOfARefusedBindingDecidesOnlyOnAnAnswer(t *testing.T) {
	t.Parallel()
	const refused = "ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server: the test says so"
	kept := accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 1)
	now := time.Now()
	ca := newTestCA(t, "client-ca@1", now, time.Hour)
	key, err := certs.KeyPEM(ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	pair := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev-cakey-client", OwnerReferences: []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: "a7", Controller: new(true)}}},
		Data:       map[string][]byte{corev1.TLSCertKey: []byte(pemOf(t, ca.Cert)), corev1.TLSPrivateKeyKey: key},
	}
	unbound := accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, bindingFails, 1)
	for _, c := range []struct {
		name  string
		kept  metav1.Condition
		read  http.HandlerFunc
		want  metav1.Condition
		fails bool
	}{
		{"no answer", kept, unanswered, kept, true},
		{"no answer, over a False", unbound, unanswered, unbound, true},
		{"the read refused", kept, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden), accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refused, 2), false},
		{"the binding there", kept, answerEmpty, accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+refused, 1), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var forbidden atomic.Bool
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				operator, kubelets := r.Header.Get("Authorization") != "", strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins")
				switch {
				case operator && forbidden.CompareAndSwap(false, true):
					answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden)(w, r)
				case operator && kubelets:
					c.read(w, r)
				case kubelets && r.Method == http.MethodPatch:
					answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid)(w, r)
				default:
					answerEmpty(w, r)
				}
			}))
			defer server.Close()
			config, err := clientcmd.Load(kubeconfigFor(t, server.URL))
			if err != nil {
				t.Fatal(err)
			}
			config.Clusters["tenant"].CertificateAuthorityData = []byte(pemOf(t, server.Certificate()))
			config.AuthInfos["lodia"].Token = "of-lodia-operator"
			kubeconfig, err := clientcmd.Write(*config)
			if err != nil {
				t.Fatal(err)
			}
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: "a7", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{c.kept}
			r := &Reconciler{Reader: fake.NewClientBuilder().WithObjects(pair.DeepCopy()).Build(), Clock: clock.RealClock{}}
			api, err := r.reach(client.ObjectKeyFromObject(cp), kubeconfig)
			if err != nil {
				t.Fatal(err)
			}
			found, _, refusals, err := r.access(t.Context(), cp, api, kubeconfig, nil)
			if len(refusals) != 1 || (err != nil) != c.fails {
				t.Errorf("a pass whose tenant refused lodia:bootstrap one binding returned %v, %v, want one refusal and an error: %t", joined(refusals), err, c.fails)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestARefusedBindingBesideOneWithoutAnAnswerKeepsATrueAccessReadyAlone(t *testing.T) {
	t.Parallel()
	const refused = "ClusterRoleBinding lodia:operator is refused by the tenant's API server: the test says so"
	for _, c := range []struct {
		name       string
		kept, want metav1.Condition
	}{
		{"True", accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 1), accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+refused, 1)},
		{"a wait", accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, "waits", 2), accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refused, 2)},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/lodia:cluster-admins"):
					unanswered(w, r)
				case r.Method == http.MethodPatch:
					answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid)(w, r)
				default:
					answerEmpty(w, r)
				}
			}))
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{c.kept}
			found, _, refusals, err := (&Reconciler{}).access(t.Context(), cp, api, nil, nil)
			if err == nil || len(refusals) != 1 {
				t.Errorf("the pass returned %v, %v, want one refusal and an error", joined(refusals), err)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestNoBindingIsMissingUnderATrueAccessReadyWhileNoBootstrapIsIssued(t *testing.T) {
	t.Parallel()
	const operator = `ClusterRoleBinding lodia:operator is refused by the tenant's API server: the test says so; no bootstrap certificate can be issued: read Secret dev-cakey-client: secrets "dev-cakey-client" not found`
	const kubelets = "ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server: the test says so"
	for _, c := range []struct {
		name string
		kept []metav1.Condition
	}{
		{"a wait", []metav1.Condition{accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer, "waits", 2)}},
		{"no condition", nil},
		{"True", []metav1.Condition{accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonBound, allBound, 1)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var allowed, made atomic.Bool
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				missing := strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins") && !made.Load()
				switch {
				case r.Method == http.MethodPatch && (strings.HasSuffix(r.URL.Path, "/lodia:operator") || missing && !allowed.Load()):
					answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden)(w, r)
				case r.Method == http.MethodGet && missing:
					answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound)(w, r)
				default:
					made.Store(made.Load() || missing)
					answerEmpty(w, r)
				}
			}))
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: "a7", Generation: 2}}
			cp.Status.Conditions = c.kept
			r := &Reconciler{Reader: fake.NewClientBuilder().Build(), Clock: clock.RealClock{}}
			for _, pass := range []struct {
				allowed bool
				refused int
				want    metav1.Condition
			}{
				{false, 2, accessReady(metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, operator+"; "+kubelets, 2)},
				{true, 1, accessReady(metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allBound+"; "+operator, 2)},
			} {
				allowed.Store(pass.allowed)
				api.seen = map[entry]*object{}
				found, _, refusals, err := r.access(t.Context(), cp, api, nil, nil)
				got := accessAfter(cp, found)
				if !equality.Semantic.DeepEqual(got, pass.want) {
					t.Errorf("after a pass that may make the missing binding, %t, AccessReady is %+v, want %+v", pass.allowed, got, pass.want)
				}
				if err != nil || len(refusals) != pass.refused {
					t.Fatalf("a pass that may make the missing binding, %t, returned %v, %v, want %d refusals", pass.allowed, joined(refusals), err, pass.refused)
				}
				if said := strings.Count(joined(refusals).Error(), "no bootstrap certificate can be issued"); said != 1 {
					t.Errorf("the refusals say %d times why no bootstrap certificate can be issued, want once: %v", said, joined(refusals))
				}
				cp.Status.Conditions = []metav1.Condition{got}
			}
			if !made.Load() {
				t.Error("no pass made the missing binding")
			}
		})
	}
}

func TestAPassWithoutAnAnswerKeepsATrueAccessReadyAlone(t *testing.T) {
	t.Parallel()
	binding := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding, Message: bindingFails, ObservedGeneration: 2}
	bound := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: "bound", ObservedGeneration: 1}
	refused := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "bound; one is refused", ObservedGeneration: 2}
	for _, c := range []struct {
		name       string
		kept, want metav1.Condition
	}{
		{"True Bound", bound, bound},
		{"True Refused", refused, refused},
		{"False Refused", metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "one is refused", ObservedGeneration: 2}, binding},
		{"a wait", metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForAPIServer, Message: "waits", ObservedGeneration: 1}, binding},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, http.HandlerFunc(unanswered))
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{c.kept}
			found, _, refusals, err := (&Reconciler{}).access(t.Context(), cp, api, nil, nil)
			if err == nil || len(refusals) != 0 {
				t.Errorf("a pass without an answer returned %v, %v, want an error and no refusal", joined(refusals), err)
			}
			if got := accessAfter(cp, found); !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAForbiddenOperatorIsRefusedWhileTheClientCACannotSignABootstrap(t *testing.T) {
	t.Parallel()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", UID: "a7", Generation: 2}}
	cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: "bound", ObservedGeneration: 1}}
	own := []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: "a7", Controller: new(true)}}
	pair := func(owners []metav1.OwnerReference) client.Object {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev-cakey-client", OwnerReferences: owners}}
	}
	for _, c := range []struct {
		name, says string
		objects    []client.Object
	}{
		{"missing", "not found", nil},
		{"not this ControlPlane's", "is not controlled by this ControlPlane", []client.Object{pair(nil)}},
		{"without a key pair", "read Secret dev-cakey-client: ", []client.Object{pair(own)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, answerStatus(http.StatusForbidden, metav1.StatusReasonForbidden))
			got, _, refusals, err := (&Reconciler{Reader: fake.NewClientBuilder().WithObjects(c.objects...).Build(), Clock: clock.RealClock{}}).access(t.Context(), cp, api, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if refused := joined(refusals); refused == nil || !strings.Contains(refused.Error(), "lodia:operator is forbidden, and no bootstrap certificate can be issued: ") || !strings.Contains(refused.Error(), c.says) {
				t.Errorf("the pass returned %v, want an error that says why the client CA signs nothing: %s", refused, c.says)
			}
			if got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonRefused || got.ObservedGeneration != 2 || !strings.HasPrefix(got.Message, "ClusterRoleBinding lodia:operator is refused by the tenant's API server: the test says so; no bootstrap certificate can be issued: ") || !strings.Contains(got.Message, c.says) {
				t.Errorf("AccessReady is %+v, want it False and Refused, naming lodia:operator and saying %q", got, c.says)
			}
		})
	}
}
