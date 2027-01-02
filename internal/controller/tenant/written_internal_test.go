// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

var renderedFile = &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"namespace": "kube-system", "name": "coredns"}, "data": map[string]any{"a": "b"}}}

func TestAnApplyThatDidNotLandIsRememberedUntilOneLands(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name       string
		answer     http.HandlerFunc
		dry, ended bool
		unwritten  []entry
	}{
		{"one that the tenant refuses", answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid), false, false, []entry{configMap.id()}},
		{"one without an answer", unanswered, false, false, []entry{configMap.id()}},
		{"one whose answer cannot be read", answering([]byte(`[]`)).ServeHTTP, false, false, []entry{configMap.id()}},
		{"one that the end of the pass comes before", answerEmpty, false, true, nil},
		{"a dry run that the tenant accepts", answerEmpty, true, false, nil},
		{"a dry run that the tenant refuses", answerStatus(http.StatusUnprocessableEntity, metav1.StatusReasonInvalid), true, false, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			var sent atomic.Int32
			var takes atomic.Bool
			var kept atomic.Pointer[[]byte]
			kept.Store(new([]byte(`{}`)))
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPatch {
					answering(*kept.Load()).ServeHTTP(w, r)
					return
				}
				sent.Add(1)
				if !takes.Load() {
					c.answer(w, r)
					return
				}
				body, _ := io.ReadAll(r.Body)
				applied, err := AnswerTo(body)
				if err != nil {
					t.Error(err)
				}
				kept.Store(&applied)
				answering(applied).ServeHTTP(w, r)
			}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if c.ended {
				cancel()
			}
			api.dry = c.dry
			if err := api.apply(ctx, renderedFile, true); (err == nil) != (c.name == "a dry run that the tenant accepts") {
				t.Fatalf("the apply returned %v", err)
			}
			if !slices.Equal(api.kept.unwritten, c.unwritten) {
				t.Errorf("the objects that did not land are %v, want %v", api.kept.unwritten, c.unwritten)
			}
			takes.Store(true)
			api.dry = false
			sent.Store(0)
			for range 2 {
				api.seen = map[entry]*object{}
				if err := api.apply(t.Context(), renderedFile, true); err != nil {
					t.Fatal(err)
				}
			}
			if sent.Load() != 1 || len(api.kept.unwritten) != 0 {
				t.Errorf("the next two passes sent it %d times and left %v as not landed, want once and nothing", sent.Load(), api.kept.unwritten)
			}
		})
	}
}

func TestNothingIsKeptOfATenantThatIsForgotten(t *testing.T) {
	t.Parallel()
	r, key := &Reconciler{}, types.NamespacedName{Namespace: "team-a", Name: "dev"}
	if _, err := r.reach(key, kubeconfigFor(t, "https://127.0.0.1:1")); err != nil || len(r.records) != 1 {
		t.Fatalf("a pass keeps %d records and returned %v, want one", len(r.records), err)
	}
	if r.forget(key); len(r.records) != 0 {
		t.Errorf("%d records are kept of a ControlPlane that is gone", len(r.records))
	}
}

func TestWhatDidNotLandGoesLastInItsTurnAndAWorkloadBehindItsFile(t *testing.T) {
	t.Parallel()
	file := readAtStart[proxy.id()]
	named := func(name string) entry { return entry{Kind: "ConfigMap", Namespace: "kube-system", Name: name} }
	objects := make([]*unstructured.Unstructured, 0, 5)
	for _, e := range []entry{named("a"), file, proxy.id(), named("b"), named("c")} {
		obj := &unstructured.Unstructured{}
		obj.SetAPIVersion("v1")
		if e.Group != "" {
			obj.SetAPIVersion(e.Group + "/v1")
		}
		obj.SetKind(e.Kind)
		obj.SetNamespace(e.Namespace)
		obj.SetName(e.Name)
		objects = append(objects, obj)
	}
	kept := &record{unwritten: []entry{named("b"), file, named("a")}}
	kept.inTurn(objects)
	got := make([]entry, 0, len(objects))
	for _, e := range entriesOf(objects) {
		got = append(got, e.id())
	}
	if want := []entry{named("c"), named("b"), file, proxy.id(), named("a")}; !slices.Equal(got, want) {
		t.Errorf("the objects go in the order %v, want %v", got, want)
	}
}

func TestNoWriteOfASecretReturnsWhatAWebhookSaidOfIt(t *testing.T) {
	t.Parallel()
	const said = "tls.key is LS0tLS1CRUdJTg"
	api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `{"status":"Failure","reason":"Forbidden","code":403,"message":"admission webhook \"probe.lodia.io\" denied the request: %s"}`, said)
	}))
	for _, c := range []struct {
		entry  entry
		repeat bool
	}{{entry{Version: "v1", Kind: "Secret", Namespace: "kube-system", Name: "konnectivity-agent"}, false}, {configMap, true}} {
		_, sent := api.send(t.Context(), c.entry, []byte(`{}`))
		for write, err := range map[string]error{"apply": sent, "merge": api.merge(t.Context(), c.entry, []byte(`{}`)), "delete": api.delete(t.Context(), c.entry, somewhere)} {
			if err == nil || !strings.Contains(err.Error(), "denied the request") || strings.Contains(err.Error(), said) != c.repeat {
				t.Errorf("a refused %s of %s returns %v, with the webhook's words: %t", write, c.entry, err, !c.repeat)
			}
		}
	}
}
