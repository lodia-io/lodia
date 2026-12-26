// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.lodia.io/lodia/internal/consistency"
)

func TestNoReconcilerHearsWhatAWebhookSaidOfASecret(t *testing.T) {
	const said = "tls.key is LS0tLS1CRUdJTg"
	refusal := &apierrors.StatusError{ErrStatus: metav1.Status{Status: metav1.StatusFailure, Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden,
		Message: `admission webhook "probe.lodia.io" denied the request: ` + said}}
	refusing := interceptor.NewClient(fake.NewClientBuilder().WithScheme(Scheme()).Build(), interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return refusal },
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return refusal
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return refusal },
		Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
			return refusal
		},
	})
	c := controllersOf(t, managerOf{cache: cacheOf{}, client: refusing, reader: &liveSecrets{}}, Inputs{Config: DefaultConfig()})
	named := metav1.ObjectMeta{Namespace: "team-a", Name: "dev-ca"}
	empty := client.RawPatch(types.MergePatchType, []byte("{}"))
	contentOf := func(configuration runtime.ApplyConfiguration) runtime.ApplyConfiguration {
		content, err := consistency.Content(configuration)
		if err != nil {
			t.Fatal(err)
		}
		return client.ApplyConfigurationFromUnstructured(content)
	}
	for name, writer := range map[string]client.Client{
		"the builder":                c.controlPlane,
		"Tenant":                     c.tenant,
		"Health":                     c.health,
		"Health's nodes":             c.nodes,
		"the rehearsal of a minor":   c.rehearsal,
		"the rehearsal of a restore": c.backupRehearsal,
		"the backup reconciler":      c.backup,
		"componentcredential":        c.credentials,
	} {
		for write, err := range map[string]error{
			"creates":  writer.Create(t.Context(), &corev1.Secret{ObjectMeta: named}),
			"patches":  writer.Patch(t.Context(), &corev1.Secret{ObjectMeta: named}, empty),
			"releases": writer.Patch(t.Context(), &metav1.PartialObjectMetadata{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}, ObjectMeta: named}, empty),
			"deletes":  writer.Delete(t.Context(), &corev1.Secret{ObjectMeta: named}),
			"applies":  writer.Apply(t.Context(), contentOf(corev1ac.Secret(named.Name, named.Namespace)), client.FieldOwner("test")),
		} {
			if !apierrors.IsForbidden(err) || !strings.HasSuffix(err.Error(), "denied the request") {
				t.Errorf("%s %s a Secret that a webhook refuses, and hears %v", name, write, err)
			}
		}
		for write, err := range map[string]error{
			"creates": writer.Create(t.Context(), &corev1.ConfigMap{ObjectMeta: named}),
			"applies": writer.Apply(t.Context(), contentOf(corev1ac.ConfigMap(named.Name, named.Namespace)), client.FieldOwner("test")),
		} {
			if !apierrors.IsForbidden(err) || !strings.HasSuffix(err.Error(), said) {
				t.Errorf("%s %s a ConfigMap that a webhook refuses, and hears %v without the reason", name, write, err)
			}
		}
	}
	if err := c.credentials.Apply(t.Context(), corev1ac.Secret(named.Name, named.Namespace), client.FieldOwner("test")); !apierrors.IsForbidden(err) || !strings.HasSuffix(err.Error(), "denied the request") {
		t.Errorf("componentcredential applies a Secret that a webhook refuses, and hears %v", err)
	}
}

func TestAWarningOfAWriteIsALineOfTheLogUnlessItIsOfASecret(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		kind := "ConfigMap"
		if strings.Contains(req.URL.Path, "/secrets") {
			kind = "Secret"
		}
		w.Header().Set("Warning", `299 - "tls.key is LS0tLS1CRUdJTg"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"apiVersion": "v1", "kind": %q, "metadata": {"namespace": "team-a", "name": "dev-ca"}}`, kind)
	}))
	t.Cleanup(server.Close)
	mapper := meta.NewDefaultRESTMapper(nil)
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Secret"), meta.RESTScopeNamespace)
	mapper.Add(corev1.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
	warned, err := client.New(&rest.Config{Host: server.URL, WarningHandlerWithContext: &Warnings{}}, client.Options{Scheme: Scheme(), Mapper: mapper})
	if err != nil {
		t.Fatal(err)
	}
	c, named := discreet{warned}, metav1.ObjectMeta{Namespace: "team-a", Name: "dev-ca"}
	for _, row := range []struct {
		object        client.Object
		configuration runtime.ApplyConfiguration
		lines         int
	}{
		{&corev1.Secret{ObjectMeta: named}, corev1ac.Secret(named.Name, named.Namespace), 0},
		{&corev1.ConfigMap{ObjectMeta: named}, corev1ac.ConfigMap(named.Name, named.Namespace), 4},
	} {
		var lines []string
		ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
		for write, err := range map[string]error{
			"create": c.Create(ctx, row.object),
			"patch":  c.Patch(ctx, row.object, client.RawPatch(types.MergePatchType, []byte("{}"))),
			"delete": c.Delete(ctx, row.object),
			"apply":  c.Apply(ctx, row.configuration, client.FieldOwner("test")),
		} {
			if err != nil {
				t.Errorf("the %s of a %T failed: %v", write, row.object, err)
			}
		}
		if len(lines) != row.lines {
			t.Errorf("four writes of a %T that the API server warns of wrote %q, want %d lines", row.object, lines, row.lines)
		}
	}
}
