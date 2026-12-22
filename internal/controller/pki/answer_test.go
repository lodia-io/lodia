// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
)

func updateSecret(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, change func(*corev1.Secret)) {
	t.Helper()
	s := secretOf(t, cp, name)
	change(s)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func TestTheAnswerNamesTheNewestWholeGenerationOfItsOwn(t *testing.T) {
	cp := controlPlane(t, "answer-generation")
	publishEndpoint(t, cp)
	r, clock := longLived(), clocktesting.NewFakePassiveClock(time.Now())
	r.Clock = clock
	expect := func(what string, want int, fails bool) {
		t.Helper()
		answered := run(t, r, freshControlPlane(t, cp))
		if (answered.Err != nil) != fails || answered.Answer.EtcdGeneration != want {
			t.Fatalf("%s: the answer names generation %d (%v), want %d", what, answered.Answer.EtcdGeneration, answered.Err, want)
		}
	}
	expect("one whole generation", 1, false)
	clock.SetTime(certs.RenewalTime(parseTLS(t, secretOf(t, cp, "dev-etcd-server-1")).Cert))
	r.Client = refusingNewPeers{controller}
	expect("a second one without its peers' certificate", 1, true)
	if secretsOf(t, cp)["dev-etcd-server-2"] == nil {
		t.Fatal("no part of the second generation was written")
	}
	r.Client = controller
	expect("a third one, whole", 3, false)

	updateSecret(t, cp, "dev-etcd-client-3", func(s *corev1.Secret) { s.Finalizers = []string{"example.com/held"} })
	deleteSecrets(t, cp, "dev-etcd-client-3")
	r.Client = refusingNewPeers{controller}
	expect("the third one with a Secret that is being deleted", 1, true)
	r.Client = controller
	expect("a fifth one, whole", 5, false)

	for name, s := range secretsOf(t, cp) {
		if etcdGeneration(name) == 5 {
			s.OwnerReferences = []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: "11111111-2222-3333-4444-555555555555", Controller: new(true)}}
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}
	}
	expect("the fifth one a predecessor's", 1, false)
}

func TestTheAnswerIsOfTheSecretsThatTheRunLeaves(t *testing.T) {
	cp := controlPlane(t, "answer-content")
	publishEndpoint(t, cp)
	r := longLived()
	answers := func() *pki.Answer {
		t.Helper()
		answered := run(t, r, freshControlPlane(t, cp))
		if answered.Err != nil {
			t.Fatal(answered.Err)
		}
		return answered.Answer
	}
	first, second, third := answers(), answers(), answers()
	if third.Generation != cp.Generation || third.EtcdGeneration != first.EtcdGeneration {
		t.Errorf("the answer is of generation %d and names etcd's %d, want %d and %d", third.Generation, third.EtcdGeneration, cp.Generation, first.EtcdGeneration)
	}
	secrets := secretsOf(t, cp)
	for name := range secrets {
		if _, hashed := third.Hashes[name]; hashed == (etcdGeneration(name) > 0) {
			t.Errorf("the answer has a hash of %s: %t", name, hashed)
		}
	}
	for name, hash := range second.Hashes {
		if name != "dev-client-ca" && name != "dev-cakey-kubeconfig-requests" && first.Hashes[name] != hash {
			t.Errorf("the run that wrote %s has another hash of it than the one that read it back", name)
		}
	}
	ca := parseTLS(t, secrets["dev-cakey-cluster"]).Cert
	if third.ClusterCA == nil || third.ClusterCA.Subject != ca.Subject.String() || !third.ClusterCA.Issued.Equal(ca.NotBefore.Add(certs.Backdate)) {
		t.Errorf("the answer's cluster CA is %+v, want %s of %s", third.ClusterCA, ca.Subject, ca.NotBefore.Add(certs.Backdate))
	}
	if got := third.ClientTrustReductionTime; got == nil || got.UTC().Format(time.RFC3339) != reductionOf(t, cp) {
		t.Errorf("the answer's time of the client CA bundle is %v, want %s", got, reductionOf(t, cp))
	}
	if len(third.ServiceAccountKeys) != 1 || third.KeysUnloaded != "" {
		t.Errorf("the answer has %d ServiceAccount keys (%s), want the one that signs", len(third.ServiceAccountKeys), third.KeysUnloaded)
	}

	deleteSecrets(t, cp, "dev-front-proxy-client")
	for name, hash := range answers().Hashes {
		if (hash != third.Hashes[name]) != (name == "dev-front-proxy-client") {
			t.Errorf("once dev-front-proxy-client was issued again %s has the hash %q, after %q", name, hash, third.Hashes[name])
		}
	}

	updateSecret(t, cp, "dev-sa-keys", func(s *corev1.Secret) { s.Data = map[string][]byte{lodiav1alpha1.SigningKeyKey: []byte("not a key")} })
	if unread := answers(); len(unread.ServiceAccountKeys) != 0 || unread.KeysUnloaded == "" {
		t.Errorf("the answer over a key that does not load has %d keys and says %q", len(unread.ServiceAccountKeys), unread.KeysUnloaded)
	}
	holdSecret(t, cp)
	held := answers()
	if want := "Secret dev-sa-keys is not this ControlPlane's, as CertificatesReady says"; len(held.ServiceAccountKeys) != 0 || held.KeysUnloaded != want {
		t.Errorf("the answer over another owner's keys has %d and says %q, want none and %q", len(held.ServiceAccountKeys), held.KeysUnloaded, want)
	}
}
