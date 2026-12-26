// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr/funcr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/tenantclient"
)

func TestAWarningOfATenantStaysOutOfTheLog(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Warning", `299 - "tls.key is LS0tLS1CRUdJTg"`)
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(server.Close)
	c, err := tenantclient.New(&rest.Config{Host: server.URL}, tenantclient.Options{Connections: 1, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	var lines []string
	ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
	if _, err := c.Do(ctx, c.Get().AbsPath("/api/v1/namespaces/kube-system/configmaps/x")); err != nil || len(lines) > 0 {
		t.Errorf("an answer with a warning returned the error %v and wrote %q into the log, want neither", err, lines)
	}
}

func TestALongDenialWithA5xxIsStillTheWebhooksVerdict(t *testing.T) {
	denial := `admission webhook "probe.lodia.io" denied the request: ` + strings.Repeat("é", 1024)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: http.StatusInternalServerError, Message: denial})
	}))
	t.Cleanup(server.Close)
	c, err := tenantclient.New(&rest.Config{Host: server.URL}, tenantclient.Options{Connections: 1, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Do(t.Context(), c.Get().AbsPath("/api/v1/namespaces/kube-system/configmaps/x"))
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		t.Fatalf("the denial returned %v, want a Status", err)
	}
	if message := status.Status().Message; len(message) > tenantclient.MaxMessage || len(message) < tenantclient.MaxMessage-utf8.UTFMax || !utf8.ValidString(message) || !strings.HasPrefix(denial, message) {
		t.Errorf("the Status says %d bytes, want the denial's first %d cut on a rune", len(message), tenantclient.MaxMessage)
	}
	if !apistatus.Refused(err) {
		t.Errorf("the denial %v is no refusal", err)
	}
}
