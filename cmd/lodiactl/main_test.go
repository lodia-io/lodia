// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

var demo = client.ObjectKey{Namespace: "team-a", Name: "demo"}

func management(t *testing.T, answer func(*lodiav1alpha1.KubeconfigRequest)) client.Client {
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
			answer(obj.(*lodiav1alpha1.KubeconfigRequest))
			return nil
		},
	}).Build()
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
	c := management(t, func(kr *lodiav1alpha1.KubeconfigRequest) {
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
	for _, tt := range []struct {
		name   string
		status lodiav1alpha1.KubeconfigRequestStatus
		want   string
		after  time.Duration
	}{
		{name: "no such ControlPlane", status: ready(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane demo in this namespace"), want: "no ControlPlane demo in this namespace"},
		{name: "a request that no policy checked", status: ready(metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced, "create another"), want: "create another"},
		{name: "a ControlPlane with no endpoint yet", status: ready(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint is not published yet"), want: "not answered in a minute: status.endpoint is not published yet", after: time.Minute},
		{name: "Lodia is down", want: "Lodia may be down", after: time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				c := management(t, func(kr *lodiav1alpha1.KubeconfigRequest) { kr.Status = tt.status })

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
