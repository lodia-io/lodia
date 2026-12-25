// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

const internalError = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"etcdserver: leader changed","code":500}`

func answering(t *testing.T, retryAfter string, status int) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(internalError))
	}))
	t.Cleanup(server.Close)
	return server
}

func TestAFailedAnswerNamesItsBodyAndRetryAfter(t *testing.T) {
	server := answering(t, "", http.StatusInternalServerError)
	_, followed, err := call(t.Context(), server.Client(), request{url: server.URL}, time.Second)
	if err == nil {
		t.Fatal("a 500 returned no error")
	}
	if followed != "" {
		t.Errorf("an answer without a Retry-After was followed: %q", followed)
	}
	for _, want := range []string{"status 500 Internal Server Error", `Retry-After ""`, `etcdserver: leader changed`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error %q does not name %q", err, want)
		}
	}
}

func TestAFollowedRetryAfterKeepsTheAnswerThatAskedForIt(t *testing.T) {
	server := answering(t, "0", http.StatusServiceUnavailable)
	_, followed, err := call(t.Context(), server.Client(), request{url: server.URL}, time.Second)
	if err == nil {
		t.Fatal("two 503s returned no error")
	}
	for _, want := range []string{"status 503 Service Unavailable", `Retry-After "0"`, `etcdserver: leader changed`} {
		if !strings.Contains(followed, want) {
			t.Errorf("the followed answer %q does not name %q", followed, want)
		}
	}
}

func TestABodyLongerThanTheBoundIsCut(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(strings.Repeat("x", 2*maxFailedBody)))
	}))
	t.Cleanup(server.Close)
	_, _, err := call(t.Context(), server.Client(), request{url: server.URL}, time.Second)
	if err == nil {
		t.Fatal("a 500 returned no error")
	}
	if got := strings.Count(err.Error(), "x"); got != maxFailedBody {
		t.Errorf("the error holds %d bytes of the body, want %d", got, maxFailedBody)
	}
}

func patched(t *testing.T, status int, answer string) (*httptest.Server, chan string) {
	t.Helper()
	asked := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		asked <- r.Method + " " + r.URL.Path + " " + r.Header.Get("Content-Type") + " " + string(body)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(server.Close)
	return server, asked
}

func TestAWriteIsAMergePatchOfTheConfigMapAndItsAnswerIsNeverAnEmptySlice(t *testing.T) {
	server, asked := patched(t, http.StatusOK, `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"apiloop"},"data":{"apiloop":"unchanged"}}`)
	empty, followed, err := call(t.Context(), server.Client(), request{url: server.URL + "/api/v1/namespaces/w/configmaps/apiloop", patch: []byte(writePatch)}, time.Second)
	if err != nil || empty || followed != "" {
		t.Fatalf("a ConfigMap answered 200 returned empty %t, followed %q, %v; want not empty, nothing followed, no error", empty, followed, err)
	}
	close(asked)
	var got []string
	for a := range asked {
		got = append(got, a)
	}
	if want := "PATCH /api/v1/namespaces/w/configmaps/apiloop application/merge-patch+json " + writePatch; len(got) != 1 || got[0] != want {
		t.Errorf("the server was asked %q, want only %q", got, want)
	}
}

func TestAChangingLoopRepeatsNoValue(t *testing.T) {
	asked := make(chan string)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		select {
		case asked <- string(body):
		case <-t.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	for _, name := range []string{"fresh", "reused"} {
		go send(t.Context(), server.Client(), request{url: server.URL, patch: []byte(writePatch), change: true}, name, 100, time.Minute, &counter{})
	}
	seen := map[string]bool{}
	for range 10 {
		body := <-asked
		if seen[body] {
			t.Fatalf("the patch %s came twice, so etcd need not store it", body)
		}
		seen[body] = true
	}
}

func TestBothLoopsSendTheConfigurationsToken(t *testing.T) {
	server, asked := authorized(t)
	fresh, reused, err := clients(&rest.Config{Host: server.URL, BearerToken: "token"})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]*http.Client{"fresh": fresh, "reused": reused} {
		if _, _, err := call(t.Context(), c, request{url: server.URL + slicePath}, time.Second); err != nil {
			t.Fatalf("the %s loop: %v", name, err)
		}
		if got := <-asked; got != "Bearer token" {
			t.Errorf("the %s loop sent Authorization %q, want the token", name, got)
		}
	}
}

func authorized(t *testing.T) (*httptest.Server, chan string) {
	t.Helper()
	asked := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked <- r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"kind":"EndpointSlice","apiVersion":"discovery.k8s.io/v1","metadata":{"name":"kubernetes"},"addressType":"IPv4","endpoints":[{"addresses":["10.0.0.1"]}]}`))
	}))
	t.Cleanup(server.Close)
	return server, asked
}

func TestAFailedWriteNamesItsBodyInTheFormTheSuiteReads(t *testing.T) {
	server := answering(t, "", http.StatusInternalServerError)
	_, _, err := call(t.Context(), server.Client(), request{url: server.URL, patch: []byte(writePatch)}, time.Second)
	if err == nil {
		t.Fatal("a 500 returned no error")
	}
	quoted, ok := strings.CutPrefix(err.Error(), `status 500 Internal Server Error, Retry-After "", body `)
	if !ok {
		t.Fatalf("the error %q does not start as test/e2e's tolerable reads it", err)
	}
	body, unquoteErr := strconv.Unquote(quoted)
	var status metav1.Status
	if unquoteErr != nil || json.Unmarshal([]byte(body), &status) != nil || status.Message != "etcdserver: leader changed" {
		t.Errorf("the body in %q is not the answer's Status, quoted: %v, %+v", err, unquoteErr, status)
	}
}
