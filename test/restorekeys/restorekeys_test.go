// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package restorekeys_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	certificatesv1 "k8s.io/api/certificates/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/versions"
)

type object struct {
	obj client.Object
	key string
}

func TestTheCleanupDeletesWhatBindsTheDataToItsSource(t *testing.T) {
	want := os.Getenv("RESTORE_KEYS_MINOR")
	if want == "" {
		t.Skip("RESTORE_KEYS_MINOR is not set; run make restore-keys")
	}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatalf("KUBEBUILDER_ASSETS is not set for Kubernetes %s", want)
	}
	env := &envtest.Environment{UseExistingCluster: new(false)}
	cfg, err := env.Start()
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	discovered, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	version, err := discovered.ServerVersion()
	if err != nil {
		t.Fatal(err)
	}
	if minor, _ := versions.Minor(version.GitVersion); minor != want {
		t.Fatalf("the API server runs %s, not Kubernetes %s", version.GitVersion, want)
	}
	t.Logf("kube-apiserver %s", version.GitVersion)
	c, err := client.New(cfg, client.Options{Scheme: clientgoscheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system-x"}}); err != nil {
		t.Fatal(err)
	}
	lease := func(namespace, name string) *coordinationv1.Lease {
		return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}, Spec: coordinationv1.LeaseSpec{HolderIdentity: new("source")}}
	}
	secret := func(name string, kind corev1.SecretType) *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceSystem}, Type: kind,
			Data: map[string][]byte{"token-id": []byte("abcdef"), "token-secret": []byte("0123456789abcdef")},
		}
	}
	deleted := []object{
		{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "source-node"}}, "/registry/minions/source-node"},
		{lease(metav1.NamespaceSystem, "kube-controller-manager"), "/registry/leases/kube-system/kube-controller-manager"},
		{lease(corev1.NamespaceNodeLease, "source-node"), "/registry/leases/kube-node-lease/source-node"},
		{certificateSigningRequest(t), "/registry/certificatesigningrequests/csr-source-node"},
		{secret("bootstrap-token-abcdef", corev1.SecretTypeBootstrapToken), "/registry/secrets/kube-system/bootstrap-token-abcdef"},
	}
	served, err := discovered.ServerResourcesForGroupVersion(certificatesv1.SchemeGroupVersion.String())
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(served.APIResources, func(r metav1.APIResource) bool { return r.Name == "podcertificaterequests" }) {
		deleted = append(deleted, object{podCertificateRequest(t), "/registry/podcertificaterequests/default/pcr"})
	} else {
		t.Logf("%s serves no podcertificaterequests", certificatesv1.SchemeGroupVersion)
	}
	kept := []object{
		{lease("kube-system-x", "l"), "/registry/leases/kube-system-x/l"},
		{secret("other", corev1.SecretTypeOpaque), "/registry/secrets/kube-system/other"},
		{&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "extension-apiserver-authentication-x", Namespace: metav1.NamespaceSystem}}, "/registry/configmaps/kube-system/extension-apiserver-authentication-x"},
		{&storagev1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "v"}, Spec: storagev1.VolumeAttachmentSpec{
			Attacher: "csi.example.com", NodeName: "source-node", Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: new("pv")},
		}}, "/registry/volumeattachments/v"},
	}
	for _, o := range slices.Concat(deleted, kept) {
		if err := c.Create(ctx, o.obj); err != nil {
			t.Fatalf("create %T %s: %v", o.obj, o.obj.GetName(), err)
		}
	}
	authentication := &corev1.ConfigMap{}
	eventually(t, func() error {
		return c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "extension-apiserver-authentication"}, authentication)
	})
	deleted = append(deleted, object{authentication.DeepCopy(), "/registry/configmaps/kube-system/extension-apiserver-authentication"})

	etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{env.ControlPlane.Etcd.URL.String()}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = etcd.Close() })
	stored := func(key string, options ...clientv3.OpOption) bool {
		t.Helper()
		response, err := etcd.Get(ctx, key, append(options, clientv3.WithCountOnly())...)
		if err != nil {
			t.Fatal(err)
		}
		return response.Count == 1
	}
	for _, o := range slices.Concat(deleted, kept) {
		if !stored(o.key) {
			t.Fatalf("the API server stores %T %s elsewhere than %s", o.obj, o.obj.GetName(), o.key)
		}
	}

	keys, revision, err := datastore.Cleanup(ctx, etcd, "5e1f7c3a-0000-4000-8000-0000000000aa", []byte(`{}`))
	if err != nil || revision == 0 || keys < int64(len(deleted)) {
		t.Fatalf("the cleanup deleted %d keys at revision %d, %v; want at least %d", keys, revision, err, len(deleted))
	}
	for _, o := range deleted {
		if stored(o.key, clientv3.WithRev(revision)) {
			t.Errorf("the cleanup left %s", o.key)
		}
	}
	for _, o := range kept {
		if !stored(o.key, clientv3.WithRev(revision)) {
			t.Errorf("the cleanup deleted %s", o.key)
		}
	}
	for _, o := range deleted[:len(deleted)-1] {
		eventually(t, func() error {
			err := c.Get(ctx, client.ObjectKeyFromObject(o.obj), o.obj)
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("%T %s is still served: %w", o.obj, o.obj.GetName(), err)
		})
	}
	for _, o := range kept {
		if err := c.Get(ctx, client.ObjectKeyFromObject(o.obj), o.obj); err != nil {
			t.Errorf("%T %s: %v", o.obj, o.obj.GetName(), err)
		}
	}
	eventually(t, func() error {
		again := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(authentication), again); err != nil {
			return err
		}
		if again.UID == authentication.UID {
			return errors.New("the API server still serves the deleted extension-apiserver-authentication")
		}
		if want := authentication.Data["client-ca-file"]; want == "" || again.Data["client-ca-file"] != want {
			return fmt.Errorf("extension-apiserver-authentication came back with client-ca-file %q, want the API server's %q", again.Data["client-ca-file"], want)
		}
		return nil
	})
}

func TestOnlyEventsAreUnderAnEtcdLease(t *testing.T) {
	want := os.Getenv("RESTORE_KEYS_MINOR")
	if want == "" {
		t.Skip("RESTORE_KEYS_MINOR is not set; run make restore-keys")
	}
	env := &envtest.Environment{UseExistingCluster: new(false)}
	flags := env.ControlPlane.GetAPIServer().Configure().Set("endpoint-reconciler-type", "none")
	for gate, on := range versions.APIServerGates {
		flags.Append("feature-gates", fmt.Sprintf("%s=%t", gate, on))
	}
	cfg, err := env.Start()
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: clientgoscheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{env.ControlPlane.Etcd.URL.String()}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = etcd.Close() })
	leased := func() (keys []string) {
		t.Helper()
		response, err := etcd.Get(t.Context(), "/registry/", clientv3.WithPrefix())
		if err != nil {
			t.Fatal(err)
		}
		for _, kv := range response.Kvs {
			if kv.GetLease() != 0 {
				keys = append(keys, string(kv.GetKey()))
			}
		}
		return keys
	}

	const event = "/registry/events/default/e"
	if err := c.Create(t.Context(), &corev1.Event{ObjectMeta: metav1.ObjectMeta{Name: "e", Namespace: metav1.NamespaceDefault}, InvolvedObject: corev1.ObjectReference{Namespace: metav1.NamespaceDefault}}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() error {
		identities := &coordinationv1.LeaseList{}
		if err := c.List(t.Context(), identities, client.InNamespace(metav1.NamespaceSystem), client.MatchingLabels{"apiserver.kubernetes.io/identity": "kube-apiserver"}); err != nil {
			return err
		}
		if len(identities.Items) == 0 || !slices.Contains(leased(), event) {
			return fmt.Errorf("%d identities of API servers, and under an etcd lease %v", len(identities.Items), leased())
		}
		return nil
	})
	for start := time.Now(); time.Since(start) < 12*time.Second; time.Sleep(500 * time.Millisecond) {
		if keys := leased(); !slices.Equal(keys, []string{event}) {
			t.Fatalf("Kubernetes %s keeps %v under an etcd lease, want the Event alone: a restore through deltas can drop a write once another expires", want, keys)
		}
	}
}

func eventually(t *testing.T, check func() error) {
	t.Helper()
	var last error
	if err := wait.PollUntilContextTimeout(t.Context(), 100*time.Millisecond, time.Minute, true, func(context.Context) (bool, error) {
		last = check()
		return last == nil, nil
	}); err != nil {
		t.Fatalf("%v: %v", err, last)
	}
}

func certificateSigningRequest(t *testing.T) *certificatesv1.CertificateSigningRequest {
	t.Helper()
	return &certificatesv1.CertificateSigningRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "csr-source-node"},
		Spec: certificatesv1.CertificateSigningRequestSpec{
			Request:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: request(t)}),
			SignerName: "example.com/restore",
			Usages:     []certificatesv1.KeyUsage{certificatesv1.UsageDigitalSignature},
		},
	}
}

func podCertificateRequest(t *testing.T) *certificatesv1.PodCertificateRequest {
	t.Helper()
	return &certificatesv1.PodCertificateRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "pcr", Namespace: metav1.NamespaceDefault},
		Spec: certificatesv1.PodCertificateRequestSpec{
			SignerName: "example.com/restore", PodName: "pod", PodUID: "5e1f7c3a-0000-4000-8000-0000000000b1",
			ServiceAccountName: "default", ServiceAccountUID: "5e1f7c3a-0000-4000-8000-0000000000b2",
			NodeName: "source-node", NodeUID: "5e1f7c3a-0000-4000-8000-0000000000b3",
			StubPKCS10Request: request(t),
		},
	}
}

func request(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "source-node"}}, key)
	if err != nil {
		t.Fatal(err)
	}
	return der
}
