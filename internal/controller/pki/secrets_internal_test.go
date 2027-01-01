// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
)

var issuedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func testCA(t *testing.T) *certs.Certificate {
	t.Helper()
	ca, err := certs.NewCA("test-ca", issuedAt, 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func applying(objs []client.Object, apply func() error) client.WithWatch {
	return interceptor.NewClient(fake.NewClientBuilder().WithObjects(objs...).Build(), interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return apply()
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return apply()
		},
	})
}

func TestASecretThatGetsAnotherCertificateOrKeyIsALineAndTheRecordOfARotationInItIsNone(t *testing.T) {
	ca := testCA(t)
	issue := func(lifetime time.Duration) map[string][]byte {
		c, err := ca.Issue(certs.Profile{CommonName: "leaf", Usages: clientAuth}, issuedAt, lifetime)
		if err != nil {
			t.Fatal(err)
		}
		content, err := tlsContent(c)
		if err != nil {
			t.Fatal(err)
		}
		return content
	}
	first, second := issue(12*time.Hour), issue(24*time.Hour)
	recorded := maps.Clone(first)
	recorded[replacedKey] = []byte("the signer before")
	kubeconfig := func(server string, content map[string][]byte) map[string][]byte {
		rendered, err := certs.Kubeconfig("dev", server, "someone", content[lodiav1alpha1.TLSCertKey], content[lodiav1alpha1.TLSCertKey], content[lodiav1alpha1.TLSPrivateKeyKey], true)
		if err != nil {
			t.Fatal(err)
		}
		return map[string][]byte{lodiav1alpha1.KubeconfigKey: rendered}
	}
	bundle := func(content map[string][]byte) map[string][]byte {
		return map[string][]byte{lodiav1alpha1.CACertKey: content[lodiav1alpha1.TLSCertKey]}
	}
	beside := func(ca, content map[string][]byte) map[string][]byte {
		return map[string][]byte{lodiav1alpha1.CACertKey: ca[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSCertKey: content[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: content[lodiav1alpha1.TLSPrivateKeyKey]}
	}
	key := func(content map[string][]byte) map[string][]byte {
		return map[string][]byte{lodiav1alpha1.SigningKeyKey: content[lodiav1alpha1.TLSPrivateKeyKey]}
	}
	const line = `"level"=0 "msg"="wrote a certificate or a key" "secret"={"name"="dev-a" "namespace"="team-a"}`
	expires := fmt.Sprintf(" \"expires\"=%q", issuedAt.Add(24*time.Hour).Format(time.RFC3339))
	for _, c := range []struct {
		name            string
		typ             corev1.SecretType
		stored, content map[string][]byte
		want            []string
	}{
		{"another certificate", corev1.SecretTypeTLS, first, second, []string{line + expires}},
		{"another certificate and the record gone", corev1.SecretTypeTLS, recorded, second, []string{line + expires}},
		{"the record gone", corev1.SecretTypeTLS, recorded, first, nil},
		{"a record", corev1.SecretTypeTLS, first, recorded, nil},
		{"another certificate in a kubeconfig", corev1.SecretTypeOpaque, kubeconfig("https://dev.example", first), kubeconfig("https://dev.example", second), []string{line + expires}},
		{"another address in a kubeconfig", corev1.SecretTypeOpaque, kubeconfig("https://dev.example", first), kubeconfig("https://elsewhere.example", first), nil},
		{"another certificate beside a CA", corev1.SecretTypeOpaque, beside(first, first), beside(first, second), []string{line + expires}},
		{"another CA beside a certificate", corev1.SecretTypeOpaque, beside(first, first), beside(second, first), nil},
		{"another key alone", corev1.SecretTypeOpaque, key(first), key(second), []string{line}},
		{"another bundle", corev1.SecretTypeOpaque, bundle(first), bundle(second), nil},
		{"the same again", corev1.SecretTypeOpaque, key(first), key(first), nil},
		{"no Secret before", corev1.SecretTypeTLS, nil, first, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			tn := newTenant(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "cp-uid"}}, issuedAt)
			s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-a", Namespace: "team-a"}, Type: c.typ, Data: c.stored}
			r := &Part{Client: applying([]client.Object{s}, func() error { return nil })}
			if c.stored != nil {
				if err := r.Get(t.Context(), client.ObjectKeyFromObject(s), s); err != nil {
					t.Fatal(err)
				}
				tn.existing[s.Name] = s
			}
			var lines []string
			ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
			r.applySecret(ctx, tn, s.Name, c.typ, c.content, nil, nil, false)
			if tn.writeErr != nil {
				t.Fatal(tn.writeErr)
			}
			if !slices.Equal(lines, c.want) {
				t.Errorf("the write logged %q, want %q", lines, c.want)
			}
		})
	}
}

func TestAWriteNamesTheVersionThatTheRunsOwnLastWriteLeft(t *testing.T) {
	r := &Part{Client: fake.NewClientBuilder().Build()}
	tn := newTenant(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "cp-uid"}}, issuedAt)
	for _, value := range []string{"created", "patched", "patched again"} {
		r.applySecret(t.Context(), tn, "dev-a", corev1.SecretTypeOpaque, map[string][]byte{"key": []byte(value)}, nil, nil, false)
		if tn.writeErr != nil {
			t.Fatal(tn.writeErr)
		}
		s := &corev1.Secret{}
		if err := r.Get(t.Context(), client.ObjectKey{Namespace: "team-a", Name: "dev-a"}, s); err != nil || string(s.Data["key"]) != value {
			t.Fatalf("the Secret holds %q, %v, want %q", s.Data["key"], err, value)
		}
	}
}

func TestAGenerationOfEtcdsCertificatesIsOneLineOnceItIsWhole(t *testing.T) {
	ca := testCA(t)
	for fails, want := range map[int][]string{
		0: {fmt.Sprintf(`"level"=0 "msg"="wrote a new generation of etcd's certificates" "generation"=2 "expires"=%q`, issuedAt.Add(24*time.Hour).Format(time.RFC3339))},
		5: nil,
	} {
		applies := 0
		r := &Part{LeafLifetime: 24 * time.Hour, Client: applying(nil, func() error {
			if applies++; applies == fails {
				return errors.New("injected: the quota is full")
			}
			return nil
		})}
		tn := newTenant(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "cp-uid"}}, issuedAt)
		var lines []string
		ctx := logf.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
		g := etcdGeneration{number: 2, roots: set{ca.Cert}}
		for _, p := range tn.etcdProfiles() {
			leaf, err := ca.Issue(p.profile, issuedAt, r.LeafLifetime)
			if err != nil {
				t.Fatal(err)
			}
			g.leaves = append(g.leaves, leaf)
		}
		if err := r.writeEtcd(ctx, tn, g); err != nil {
			t.Fatal(err)
		}
		if applies != 5 || !slices.Equal(lines, want) {
			t.Errorf("a generation whose write %d fails took %d writes and logged %q, want 5 and %q", fails, applies, lines, want)
		}
	}
}

func TestTheGenerationThatAnEtcdMayTakeIsTheNewestWhateverTheOrder(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "ns", UID: "cp-uid"}}
	cp.APIVersion, cp.Kind = lodiav1alpha1.GroupVersion.String(), "ControlPlane"
	mine := []metav1.OwnerReference{{APIVersion: cp.APIVersion, Kind: cp.Kind, Name: cp.Name, UID: cp.UID, Controller: new(true)}}
	other := []metav1.OwnerReference{{APIVersion: cp.APIVersion, Kind: cp.Kind, Name: cp.Name, UID: "other-uid", Controller: new(true)}}
	now := metav1.NewTime(time.Now())
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}
	for _, c := range []struct {
		name   string
		newest metav1.ObjectMeta
		want   int
	}{
		{"whole", metav1.ObjectMeta{Labels: labels, OwnerReferences: mine}, 12},
		{"without its label", metav1.ObjectMeta{OwnerReferences: mine}, 11},
		{"being deleted", metav1.ObjectMeta{Labels: labels, OwnerReferences: mine, DeletionTimestamp: &now}, 11},
		{"another owner's", metav1.ObjectMeta{Labels: labels, OwnerReferences: other}, 11},
		{"nobody's", metav1.ObjectMeta{Labels: labels}, 11},
	} {
		t.Run(c.name, func(t *testing.T) {
			tn := newTenant(cp, now.Time)
			for _, g := range []int{2, 9, 11, 12} {
				for _, role := range contract.EtcdCertificateRoles() {
					s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Labels: labels, OwnerReferences: mine}}
					if g == 12 {
						s.ObjectMeta = c.newest
					}
					s.Name, s.Namespace = contract.EtcdCertificateSecretName(cp.Name, role, g), cp.Namespace
					tn.existing[s.Name] = s
				}
			}
			for range 64 {
				if got := tn.completeEtcdGeneration(); got != c.want {
					t.Fatalf("an Etcd may take generation %d, want %d", got, c.want)
				}
			}
		})
	}
}

func TestNoPodCanStartOnASecretThatIsMissingOrEmptyOrLacksWhatItNeeds(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{}
	cp.Name = "dev"
	whole := func() *tenant {
		tn := newTenant(cp, issuedAt)
		for _, suffix := range names(false) {
			tn.existing[tn.name(suffix)] = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: tn.name(suffix)}, Data: map[string][]byte{lodiav1alpha1.TLSCertKey: []byte("some")}}
		}
		return tn
	}
	for want, change := range map[string]func(*tenant){
		"":                          func(*tenant) {},
		"dev-front-proxy-client":    func(tn *tenant) { delete(tn.existing, "dev-front-proxy-client") },
		"dev-kubelet-signer":        func(tn *tenant) { tn.existing["dev-kubelet-signer"].Data[lodiav1alpha1.TLSCertKey] = []byte{} },
		"dev-sa-keys":               func(tn *tenant) { tn.lost[lodiav1alpha1.RotationCredentialServiceAccountKey] = "lost" },
		"dev-encryption-config":     func(tn *tenant) { tn.lost[lodiav1alpha1.RotationCredentialEncryptionKey] = "it lacks a key" },
		"dev-apiserver-etcd-client": func(tn *tenant) { tn.etcdPairAwaited = true },
	} {
		tn := whole()
		change(tn)
		if got := strings.Join(tn.unusable(), " "); got != want {
			t.Errorf("no pod can start on %q, want %q", got, want)
		}
	}
}
