// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// A read of a refused binding that gets no answer keeps AccessReady as it was; one the tenant answers, every binding held, one missing or its read refused, decides it.
func TestTheReadOfARefusedBindingDecidesOnlyOnAnAnswer(t *testing.T) {
	kept := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound", ObservedGeneration: 1}
	const refused = "ClusterRoleBinding lodia:operator is refused by the tenant's API server; ClusterRoleBinding lodia:kubelet-api-admins is refused by the tenant's API server; the reason is in Lodia's log"
	status := func(code int, reason metav1.StatusReason) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason, Message: "the test says so"})
		}
	}
	held := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"ClusterRoleBinding","apiVersion":"rbac.authorization.k8s.io/v1","metadata":{"name":"refused"}}`))
	}
	unanswered := func(w http.ResponseWriter) {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	missing := metav1.Condition{Type: kept.Type, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: refused, ObservedGeneration: 2}
	for _, c := range []struct {
		name             string
		operator, second func(http.ResponseWriter)
		want             metav1.Condition
	}{
		{"no answer", unanswered, held, kept},
		{"missing", status(http.StatusNotFound, metav1.StatusReasonNotFound), held, missing},
		{"the read refused", status(http.StatusForbidden, metav1.StatusReasonForbidden), held, missing},
		{"the second missing", held, status(http.StatusNotFound, metav1.StatusReasonNotFound), missing},
		{"every one held", held, held, metav1.Condition{Type: kept.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: kept.Message + "; " + refused, ObservedGeneration: 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				refusedOne := strings.HasSuffix(r.URL.Path, "/lodia:operator") || strings.HasSuffix(r.URL.Path, "/lodia:kubelet-api-admins")
				switch {
				case r.Method == http.MethodPatch && refusedOne:
					status(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid)(w)
				case r.Method == http.MethodPatch:
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{}`))
				case strings.HasSuffix(r.URL.Path, "/lodia:operator"):
					c.operator(w)
				default:
					c.second(w)
				}
			}))
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{kept}
			got, _, refusals, err := (&Reconciler{}).access(t.Context(), cp, api, nil, nil)
			if len(refusals) != 2 || (err != nil) != (c.name == "no answer") {
				t.Errorf("a pass whose tenant refused two bindings returned %v, %v", joined(refusals), err)
			}
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAPassWithoutAnAnswerKeepsATrueAccessReadyAlone(t *testing.T) {
	const unconfirmed = "the tenant has not confirmed the bindings since its API server became ready; the error is in the log"
	binding := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonBinding, Message: unconfirmed, ObservedGeneration: 2}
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
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
					_ = conn.Close()
				}
			}))
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "dev", Generation: 2}}
			cp.Status.Conditions = []metav1.Condition{c.kept}
			got, _, refusals, err := (&Reconciler{}).access(t.Context(), cp, api, nil, nil)
			if err == nil || len(refusals) != 0 {
				t.Errorf("a pass without an answer returned %v, %v, want an error and no refusal", joined(refusals), err)
			}
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("AccessReady is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAForbiddenOperatorIsRefusedWhileTheClientCACannotSignABootstrap(t *testing.T) {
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
		{"without a key pair", "secret dev-cakey-client: ", []client.Object{pair(own)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: "forbidden"})
			}))
			got, _, refusals, err := (&Reconciler{Reader: fake.NewClientBuilder().WithObjects(c.objects...).Build(), Clock: clock.RealClock{}}).access(t.Context(), cp, api, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if refused := joined(refusals); refused == nil || !strings.Contains(refused.Error(), "lodia:operator is forbidden, and no bootstrap certificate can be issued: ") || !strings.Contains(refused.Error(), c.says) {
				t.Errorf("the pass returned %v, want an error that says why the client CA signs nothing: %s", refused, c.says)
			}
			if got.Status != metav1.ConditionFalse || got.Reason != lodiav1alpha1.ReasonRefused || got.ObservedGeneration != 2 || !strings.HasPrefix(got.Message, "ClusterRoleBinding lodia:operator is refused by the tenant's API server") {
				t.Errorf("AccessReady is %+v, want it False and Refused, naming lodia:operator", got)
			}
		})
	}
}
