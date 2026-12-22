// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package controlplane_test

import (
	"net"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/testenv"
)

func TestTheCertificatesForAnAddressAreWrittenInThePassThatFindsIt(t *testing.T) {
	const address = "203.0.113.20"
	cp := controlPlane(t, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint = lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}}
	})
	b := operatorAt(k8s, revisionA)
	buildertest.Certify(t, b, cp)
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonWaitingForEndpoint {
		t.Fatalf("CertificatesReady is %+v before the load balancers have an address, want False WaitingForEndpoint", c)
	}
	for _, name := range []string{lodiav1alpha1.APIServerServiceName(cp.Name), lodiav1alpha1.KonnectivityServiceName(cp.Name)} {
		svc := &corev1.Service{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, svc); err != nil {
			t.Fatal(err)
		}
		svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: address, IPMode: new(corev1.LoadBalancerIPModeVIP)}}
		if err := k8s.Status().Update(t.Context(), svc); err != nil {
			t.Fatal(err)
		}
	}
	buildertest.Decide(t, b, cp)
	mustPass(t, b, cp)
	if host := get(t, cp).Status.Endpoint.APIServer.Host; host != address {
		t.Fatalf("status.endpoint has the API server at %q, want %s", host, address)
	}
	for _, name := range []lodiav1alpha1.Secret{lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.KonnectivityServerSecret} {
		secret := &corev1.Secret{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name.Name(cp.Name)}, secret); err != nil {
			t.Errorf("the pass that found the address left no %s: %v", name.Name(cp.Name), err)
			continue
		}
		chain, err := certs.ParseCerts(secret.Data[lodiav1alpha1.TLSCertKey])
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(chain[0].IPAddresses, net.ParseIP(address).Equal) {
			t.Errorf("%s is for %v, want %s among them", secret.Name, chain[0].IPAddresses, address)
		}
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue {
		t.Errorf("CertificatesReady is %+v after the pass that found the address, want True", c)
	}
}

func TestTheRotationsOfAPausedOrDeletedTenantSayWhyAndNoSecretIsWritten(t *testing.T) {
	for _, row := range []struct {
		name, reason string
		change       func(*testing.T, *lodiav1alpha1.ControlPlane)
	}{
		{"paused", lodiav1alpha1.ReasonPaused, pause},
		{"being deleted", lodiav1alpha1.ReasonControlPlaneNotFound, startDeletion},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := ran(t)
			rotations := []*lodiav1alpha1.CredentialRotation{
				rotate(t, cp, "client", lodiav1alpha1.RotationCredentialClientCA),
				rotate(t, cp, "requests", lodiav1alpha1.RotationCredentialKubeconfigRequestCA),
			}
			row.change(t, cp)
			buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.FrontProxyClientSecret.Name(cp.Name))
			var requests testenv.Requests
			b := operatorAt(requests.Writes(k8s), revisionA)
			for range 2 {
				mustPass(t, b, cp)
			}
			if sent := requests.Take(); slices.ContainsFunc(sent, func(request string) bool { return strings.HasPrefix(request, "apply Secret") }) {
				t.Errorf("the passes sent %q, want no Secret written", sent)
			}
			for _, rotation := range rotations {
				if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(rotation), rotation); err != nil {
					t.Fatal(err)
				}
				if c := meta.FindStatusCondition(rotation.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionFalse || c.Reason != row.reason {
					t.Errorf("Ready of CredentialRotation %s is %+v, want False %s", rotation.Name, c, row.reason)
				}
			}
		})
	}
}

func rotate(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, credential lodiav1alpha1.RotationCredential) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	rotation := &lodiav1alpha1.CredentialRotation{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace},
		Spec:       lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}, Credential: credential, RequestedBy: "alice"},
	}
	if err := k8s.Create(t.Context(), rotation); err != nil {
		t.Fatal(err)
	}
	return rotation
}
