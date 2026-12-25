// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

var demo = client.ObjectKey{Namespace: "team-a", Name: "demo"}

func management(t *testing.T, answer func(*lodiav1alpha1.KubeconfigRequest) error) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{lodiav1alpha1.AddToScheme, authenticationv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if review, ok := obj.(*authenticationv1.SelfSubjectReview); ok {
				review.Status.UserInfo.Username = "serhii"
				return nil
			}
			return c.Create(ctx, obj, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			return answer(obj.(*lodiav1alpha1.KubeconfigRequest))
		},
	}).Build()
}

func TestTheFlagsLeadToTheControlPlaneThatTheyName(t *testing.T) {
	file := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(file, []byte(`apiVersion: v1
kind: Config
current-context: here
clusters:
- {name: here, cluster: {server: "https://here.example"}}
- {name: there, cluster: {server: "https://there.example"}}
contexts:
- {name: here, context: {cluster: here, namespace: team-a}}
- {name: there, context: {cluster: there}}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name  string
		flags []string
		host  string
		want  arguments
	}{
		{name: "none", host: "https://here.example", want: arguments{controlPlane: demo}},
		{
			name: "all", flags: []string{"--context", "there", "-n", "team-b", "--access", "View", "--duration", "24h"}, host: "https://there.example",
			want: arguments{controlPlane: client.ObjectKey{Namespace: "team-b", Name: "demo"}, access: lodiav1alpha1.KubeconfigAccessView, duration: 24 * time.Hour},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var stderr strings.Builder

			got, err := parse(append([]string{"kubeconfig", "demo", "--kubeconfig", file}, tt.flags...), &stderr)
			if err != nil {
				t.Fatal(err)
			}

			if got.management.Host != tt.host {
				t.Errorf("asks %s, want %s", got.management.Host, tt.host)
			}
			got.management.WarningHandler.HandleWarningHeader(299, "", "deprecated")
			if !strings.Contains(stderr.String(), "deprecated") {
				t.Errorf("a warning of the API server is not on stderr, which holds %q", stderr.String())
			}
			got.management = nil
			if got != tt.want {
				t.Errorf("asks for %+v, want %+v", got, tt.want)
			}
		})
	}
}

func ready(status metav1.ConditionStatus, reason, message string) lodiav1alpha1.KubeconfigRequestStatus {
	return lodiav1alpha1.KubeconfigRequestStatus{Conditions: []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: status, Reason: reason, Message: message}}}
}

func TestTheKubeconfigSignsInWithAKeyThatTheRequestDoesNotHold(t *testing.T) {
	ca, err := certs.NewCA("request CA", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var asked lodiav1alpha1.KubeconfigRequestSpec
	reads := 0
	c := management(t, func(kr *lodiav1alpha1.KubeconfigRequest) error {
		if reads++; reads == 1 {
			return apierrors.NewInternalError(errors.New("etcdserver: leader changed"))
		}
		asked = kr.Spec
		block, rest := pem.Decode(kr.Spec.Request)
		if block == nil || len(rest) != 0 {
			t.Fatalf("the request is not one PEM block:\n%s", kr.Spec.Request)
		}
		csr, err := x509.ParseCertificateRequest(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := ca.Sign(certs.Profile{CommonName: "lodia:user:serhii"}, csr.PublicKey, time.Now(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		certPEM, err := certs.CertPEM(cert)
		if err != nil {
			t.Fatal(err)
		}
		kr.Status = ready(metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "issued")
		if kr.Status.Kubeconfig, err = certs.Kubeconfig("demo", "https://demo.example:6443", "lodia:user:serhii", []byte("CA"), certPEM, nil, true); err != nil {
			t.Fatal(err)
		}
		return nil
	})

	kubeconfig, err := request(t.Context(), c, demo, lodiav1alpha1.KubeconfigAccessView, 2*time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	want := lodiav1alpha1.KubeconfigRequestSpec{
		ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "demo"}, Username: "serhii", Access: lodiav1alpha1.KubeconfigAccessView, ExpirationSeconds: 7200,
	}
	if diff := cmp.Diff(want, asked, cmpopts.IgnoreFields(want, "Request")); diff != "" {
		t.Errorf("what is asked for (-want +got):\n%s", diff)
	}
	config, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	if config.Host != "https://demo.example:6443" || string(config.CAData) != "CA" {
		t.Errorf("the kubeconfig leads to %s with the CA %q, want what Lodia answered", config.Host, config.CAData)
	}
	if _, err := tls.X509KeyPair(config.CertData, config.KeyData); err != nil {
		t.Errorf("the kubeconfig's key is not that of its certificate: %v", err)
	}
}

func TestARequestThatIsNotAnsweredSaysWhy(t *testing.T) {
	always := func(err error) func(int) error { return func(int) error { return err } }
	for _, tt := range []struct {
		name   string
		status lodiav1alpha1.KubeconfigRequestStatus
		read   func(reads int) error
		want   string
		after  time.Duration
	}{
		{name: "no such ControlPlane", read: always(nil), status: ready(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane demo in this namespace"), want: "no ControlPlane demo in this namespace"},
		{name: "a request that no policy checked", read: always(nil), status: ready(metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced, "create another"), want: "create another"},
		{name: "a ControlPlane with no endpoint yet", read: always(nil), status: ready(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint is not published yet"), want: "not answered in a minute: status.endpoint is not published yet", after: time.Minute},
		{name: "a requester who may not read the request", read: always(apierrors.NewForbidden(schema.GroupResource{}, "demo", errors.New("no get"))), want: "no get"},
		{name: "a request that is gone", read: always(apierrors.NewNotFound(schema.GroupResource{}, "demo")), want: "not found"},
		{name: "a management cluster that answers no read", read: always(apierrors.NewServiceUnavailable("etcd is away")), want: "not answered in a minute: etcd is away", after: time.Minute},
		{name: "Lodia is down, and one read failed", read: func(reads int) error {
			if reads == 1 {
				return apierrors.NewServiceUnavailable("etcd is away")
			}
			return nil
		}, want: "Lodia may be down", after: time.Minute},
		{name: "a read that fails after the deadline", read: func(int) error {
			time.Sleep(time.Minute + time.Second)
			return context.DeadlineExceeded
		}, want: "Lodia may be down", after: time.Minute + time.Second},
		{name: "Lodia is down", read: always(nil), want: "Lodia may be down", after: time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start, reads := time.Now(), 0
				c := management(t, func(kr *lodiav1alpha1.KubeconfigRequest) error {
					kr.Status = tt.status
					reads++
					return tt.read(reads)
				})

				_, err := request(t.Context(), c, demo, "", 0)

				if err == nil || !strings.Contains(err.Error(), "in namespace team-a: ") || !strings.HasSuffix(err.Error(), tt.want) {
					t.Errorf("failed with %v, want the request's namespace and at the end %q", err, tt.want)
				}
				if took := time.Since(start); took != tt.after {
					t.Errorf("gave up after %s, want %s", took, tt.after)
				}
			})
		})
	}
}
