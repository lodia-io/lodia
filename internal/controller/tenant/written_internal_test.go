// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	lodiasEntry = `{"manager":"lodia/tenant","operation":"Apply","apiVersion":"v1","time":"2026-12-23T10:00:00Z","fieldsType":"FieldsV1","fieldsV1":{"f:data":{"f:Corefile":{}}}}`
	leftByApply = `{"metadata":{"uid":"7a3c","resourceVersion":"42","generation":1,"managedFields":[` + lodiasEntry + `]},"status":{"updatedReplicas":1}}`
)

func TestAnApplyIsSentOnlyWhereTheObjectIsNotAsTheLastOneLeftIt(t *testing.T) {
	with := func(old, changed string) string {
		t.Helper()
		if !strings.Contains(leftByApply, old) {
			t.Fatalf("the object has no %s", old)
		}
		return strings.Replace(leftByApply, old, changed, 1)
	}
	for _, c := range []struct {
		name, body, found string
		sent              int32
	}{
		{"nothing has changed", `{"data":"a"}`, leftByApply, 0},
		{"the version of the object has", `{"data":"a"}`, with(`"42"`, `"43"`), 0},
		{"its status has", `{"data":"a"}`, with(`"updatedReplicas":1`, `"updatedReplicas":2`), 0},
		{"another manager has an entry", `{"data":"a"}`, with(`"managedFields":[`, `"managedFields":[{"manager":"kubectl","operation":"Update"},`), 0},
		{"the render has changed", `{"data":"b"}`, leftByApply, 1},
		{"it is another object of that name", `{"data":"a"}`, with(`"7a3c"`, `"7a3d"`), 1},
		{"its generation has changed", `{"data":"a"}`, with(`"generation":1`, `"generation":2`), 1},
		{"another manager has taken a field", `{"data":"a"}`, with(`"f:Corefile":{}`, ``), 1},
		{"Lodia has applied it again since", `{"data":"a"}`, with(`10:00:00Z`, `10:00:01Z`), 1},
		{"Lodia's entry is gone", `{"data":"a"}`, with(lodiasEntry, ``), 1},
		{"it is gone", `{"data":"a"}`, "", 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			var found atomic.Pointer[string]
			var sent atomic.Int32
			found.Store(new(leftByApply))
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch now := *found.Load(); {
				case r.Method == http.MethodPatch:
					sent.Add(1)
					answering([]byte(leftByApply)).ServeHTTP(w, r)
				case now == "":
					answerStatus(http.StatusNotFound, metav1.StatusReasonNotFound)(w, r)
				default:
					answering([]byte(now)).ServeHTTP(w, r)
				}
			}))
			if err := api.apply(t.Context(), configMap, []byte(`{"data":"a"}`)); err != nil || sent.Load() != 1 {
				t.Fatalf("the first apply returned %v and sent %d requests, want one", err, sent.Load())
			}
			found.Store(&c.found)
			for _, api := range []tenantAPI{api.dryRun(), api} {
				api.seen = map[entry]*object{}
				sent.Store(0)
				if err := api.apply(t.Context(), configMap, []byte(c.body)); err != nil || sent.Load() != c.sent {
					t.Errorf("the next pass, a dry run: %t, returned %v and sent %d applies, want %d", api.dry, err, sent.Load(), c.sent)
				}
			}
		})
	}
}

func TestOnlyAnApplyThatLandedIsRemembered(t *testing.T) {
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
			var answer atomic.Pointer[http.HandlerFunc]
			answer.Store(&c.answer)
			api := standingIn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPatch {
					answerEmpty(w, r)
					return
				}
				sent.Add(1)
				(*answer.Load())(w, r)
			}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if c.ended {
				cancel()
			}
			api.dry = c.dry
			if err := api.apply(ctx, configMap, []byte(`{"data":"a"}`)); (err == nil) != (c.name == "a dry run that the tenant accepts") {
				t.Fatalf("the apply returned %v", err)
			}
			if !slices.Equal(api.kept.unwritten, c.unwritten) {
				t.Errorf("the objects that did not land are %v, want %v", api.kept.unwritten, c.unwritten)
			}
			answer.Store(new(http.HandlerFunc(answerEmpty)))
			api.dry = false
			sent.Store(0)
			for range 2 {
				if err := api.apply(t.Context(), configMap, []byte(`{"data":"a"}`)); err != nil {
					t.Fatal(err)
				}
			}
			if sent.Load() != 1 || len(api.kept.unwritten) != 0 {
				t.Errorf("the next two passes sent it %d times and left %v as not landed, want once and nothing", sent.Load(), api.kept.unwritten)
			}
		})
	}
}

func TestWhatDidNotLandGoesLastInItsTurnAndAWorkloadBehindItsFile(t *testing.T) {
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
