// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"maps"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	endpointHost = "203.0.113.10"
	endpointPort = 443
	certSAN      = "api.example.test"
)

var (
	k8s           client.Client
	scheme        *runtime.Scheme
	controller    client.Client
	apiReader     client.Reader
	controllerCfg *rest.Config
	pkiClient     client.Client
	pkiReader     client.Reader
	pkiCfg        *rest.Config

	serverAuth       = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	clientAuth       = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	serverClientAuth = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	stamped          = regexp.MustCompile(`^[a-z-]+@[0-9]+$`)
)

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the certificates' tests")
	env := buildertest.Start(testenv.Options{EnforceOwnerReferences: true})
	k8s, scheme = env.Client, env.Scheme
	controllerCfg, pkiCfg = env.AsController(controlplane.Name), env.AsController("pki")
	clients := func(cfg *rest.Config) (client.Client, client.Reader) {
		cached, err := client.New(cfg, client.Options{Scheme: scheme, Cache: &client.CacheOptions{Reader: k8s}})
		if err != nil {
			env.Fatal("a controller's client", err)
		}
		live, err := client.New(cfg, client.Options{Scheme: scheme})
		if err != nil {
			env.Fatal("a controller's reader", err)
		}
		return cached, live
	}
	controller, apiReader = clients(controllerCfg)
	pkiClient, pkiReader = clients(pkiCfg)
	startComponentTenant(env)
	os.Exit(env.Finish(m.Run()))
}

func TestEveryCertificateVerifiesAgainstItsCA(t *testing.T) {
	start := time.Now()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-table")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)
	ca := func(suffix string) *x509.Certificate {
		t.Helper()
		c := parseTLS(t, secrets["dev-cakey-"+suffix]).Cert
		if !strings.HasPrefix(c.Subject.CommonName, suffix+"-ca@") || !stamped.MatchString(c.Subject.CommonName) {
			t.Errorf("the %s CA is %q, want %s-ca@<unix nanoseconds>", suffix, c.Subject.CommonName, suffix)
		}
		if c.CheckSignatureFrom(c) != nil || !c.IsCA {
			t.Errorf("the %s CA is not a self-signed root", suffix)
		}
		return c
	}
	cluster, clientCA, frontProxy, etcd, requests := ca("cluster"), ca("client"), ca("front-proxy"), ca("etcd"), ca("kubeconfig-requests")
	ns, n := cp.Namespace, "dev-etcd"
	forms := func(names ...string) []string {
		var out []string
		for _, s := range names {
			out = append(out, s, s+"."+ns, s+"."+ns+".svc", s+"."+ns+".svc.cluster.local")
		}
		return out
	}

	rows := []struct {
		secret         string
		ca             *x509.Certificate
		cn             string
		orgs, dns, ips []string
		usages         []x509.ExtKeyUsage
		isCA           bool
	}{
		{"dev-kubelet-signer", clientCA, "kubelet-signer@", nil, nil, nil, nil, true},
		{"dev-apiserver-serving", cluster, "kube-apiserver", nil,
			[]string{"kubernetes", "kubernetes.default", "kubernetes.default.svc", "kubernetes.default.svc.cluster.local",
				"dev-kube-apiserver", "dev-kube-apiserver." + ns, "dev-kube-apiserver." + ns + ".svc", "localhost", certSAN},
			[]string{"10.96.0.1", "127.0.0.1", endpointHost}, serverAuth, false},
		{"dev-apiserver-kubelet-client", cluster, "kube-apiserver-kubelet-client", []string{"lodia:kubelet-api-admins"}, nil, nil, clientAuth, false},
		{"dev-front-proxy-client", frontProxy, "front-proxy-client", nil, nil, nil, clientAuth, false},
		{"dev-apiserver-etcd-client", etcd, "kube-apiserver-etcd-client", nil, nil, nil, clientAuth, false},
		{"dev-konnectivity-server", cluster, "konnectivity-server", nil, []string{"localhost"}, []string{"127.0.0.1", endpointHost}, serverAuth, false},
		{"dev-konnectivity-kubeconfig", clientCA, "system:konnectivity-server", nil, nil, nil, clientAuth, false},
		{"dev-controller-manager-kubeconfig", clientCA, "system:kube-controller-manager", nil, nil, nil, clientAuth, false},
		{"dev-scheduler-kubeconfig", clientCA, "system:kube-scheduler", nil, nil, nil, clientAuth, false},
		{"dev-lodia-kubeconfig", clientCA, "lodia:operator", nil, nil, nil, clientAuth, false},
		{"dev-etcd-server-1", etcd, n, nil, slices.Concat([]string{n + "-local"}, forms(n+"-client", "*."+n+"-peer"), []string{"localhost"}), []string{"127.0.0.1"}, serverClientAuth, false},
		{"dev-etcd-peer-1", etcd, n + "-peer", nil, forms(n+"-peer", "*."+n+"-peer"), nil, serverClientAuth, false},
		{"dev-etcd-backup-restore-1", etcd, n + "-backup-restore", nil, slices.Concat([]string{n + "-local"}, forms(n+"-client", "*."+n+"-peer"), []string{"localhost"}), []string{"127.0.0.1"}, serverAuth, false},
		{"dev-etcd-client-1", etcd, n + "-client", nil, nil, nil, clientAuth, false},
	}
	for _, row := range rows {
		t.Run(row.secret, func(t *testing.T) {
			c := leafOf(t, secrets[row.secret])
			if err := certs.Verify(c.Cert, row.ca, time.Now()); err != nil {
				t.Fatal(err)
			}
			if cn := c.Cert.Subject.CommonName; cn != row.cn && (!row.isCA || !strings.HasPrefix(cn, row.cn) || !stamped.MatchString(cn)) {
				t.Errorf("CN %q, want %q", cn, row.cn)
			}
			if !slices.Equal(c.Cert.Subject.Organization, row.orgs) {
				t.Errorf("O %v, want %v", c.Cert.Subject.Organization, row.orgs)
			}
			if got := slices.Sorted(slices.Values(c.Cert.DNSNames)); !slices.Equal(got, slices.Sorted(slices.Values(row.dns))) {
				t.Errorf("DNS SANs %v, want %v", got, row.dns)
			}
			var ips []string
			for _, ip := range c.Cert.IPAddresses {
				ips = append(ips, ip.String())
			}
			if slices.Sort(ips); !slices.Equal(ips, slices.Sorted(slices.Values(row.ips))) {
				t.Errorf("IP SANs %v, want %v", ips, row.ips)
			}
			if !slices.Equal(c.Cert.ExtKeyUsage, row.usages) {
				t.Errorf("extended key usages %v, want %v", c.Cert.ExtKeyUsage, row.usages)
			}
			if c.Cert.IsCA != row.isCA || (row.isCA && (!c.Cert.MaxPathLenZero || c.Cert.MaxPathLen != 0)) {
				t.Errorf("CA:%t with path length %d (zero: %t), want CA:%t with path length 0", c.Cert.IsCA, c.Cert.MaxPathLen, c.Cert.MaxPathLenZero, row.isCA)
			}
			if c.Cert.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
				t.Error("no digitalSignature key usage")
			}
			if c.Cert.NotAfter.After(row.ca.NotAfter) {
				t.Errorf("expires at %s, after its CA at %s", c.Cert.NotAfter, row.ca.NotAfter)
			}
			if issued := c.Cert.NotBefore.Add(certs.Backdate); issued.Before(start.Add(-time.Second)) || issued.After(time.Now()) {
				t.Errorf("valid from %s, want five minutes before its issuance", c.Cert.NotBefore)
			}
		})
	}
	for name, c := range map[string]*x509.Certificate{"cluster": cluster, "client": clientCA, "front-proxy": frontProxy, "etcd": etcd, "kubeconfig-requests": requests} {
		if issued := c.NotBefore.Add(certs.Backdate); issued.Before(start.Add(-time.Second)) || issued.After(time.Now()) {
			t.Errorf("the %s CA is valid from %s, want five minutes before its issuance", name, c.NotBefore)
		}
	}

	signer := parseTLS(t, secrets["dev-kubelet-signer"]).Cert
	for _, bundle := range []struct {
		secret string
		certs  []*x509.Certificate
	}{
		{"dev-ca-bundle", []*x509.Certificate{cluster}},
		{"dev-client-ca", []*x509.Certificate{signer, clientCA, requests}},
		{"dev-front-proxy-ca", []*x509.Certificate{frontProxy}},
		{"dev-etcd-ca", []*x509.Certificate{etcd}},
		{"dev-etcd-ca-1", []*x509.Certificate{etcd}},
	} {
		want, err := certs.Bundle(bundle.certs...)
		if err != nil {
			t.Fatal(err)
		}
		if got := secrets[bundle.secret].Data[lodiav1alpha1.CACertKey]; !bytes.Equal(got, want) {
			t.Errorf("%s is not the bundle of %v", bundle.secret, subjects(bundle.certs))
		}
	}

	key, err := certs.ParseKey(secrets["dev-sa-keys"].Data[lodiav1alpha1.SigningKeyKey])
	if err != nil {
		t.Fatal(err)
	}
	if rsaKey, ok := key.(*rsa.PrivateKey); !ok || rsaKey.N.BitLen() != 2048 {
		t.Errorf("signing.key is %T, want RSA 2048", key)
	}
	if block, _ := pem.Decode(secrets["dev-sa-keys"].Data[lodiav1alpha1.SigningKeyKey]); block == nil || block.Type != "PRIVATE KEY" {
		t.Error("signing.key is not PKCS#8")
	}

	var enc apiserverv1.EncryptionConfiguration
	if err := yaml.Unmarshal(secrets["dev-encryption-config"].Data[lodiav1alpha1.EncryptionConfigKey], &enc); err != nil {
		t.Fatal(err)
	}
	if len(enc.Resources) != 1 || !slices.Equal(enc.Resources[0].Resources, []string{"secrets"}) || len(enc.Resources[0].Providers) != 1 || enc.Resources[0].Providers[0].Secretbox == nil {
		t.Fatalf("encryption configuration: %+v", enc)
	}
	if keys := enc.Resources[0].Providers[0].Secretbox.Keys; len(keys) != 1 {
		t.Errorf("%d secretbox keys, want 1", len(keys))
	} else if secret, err := base64.StdEncoding.DecodeString(keys[0].Secret); err != nil || len(secret) != 32 {
		t.Errorf("secretbox key of %d bytes (%v), want 32", len(secret), err)
	}

	clusterPEM, err := certs.CertPEM(cluster)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []struct {
		secret, user string
		embed        bool
	}{
		{"dev-konnectivity-kubeconfig", "system:konnectivity-server", false},
		{"dev-controller-manager-kubeconfig", "system:kube-controller-manager", false},
		{"dev-scheduler-kubeconfig", "system:kube-scheduler", false},
		{"dev-lodia-kubeconfig", "lodia:operator", true},
	} {
		s := secrets[k.secret]
		raw, err := clientcmd.Load(s.Data[lodiav1alpha1.KubeconfigKey])
		if err != nil {
			t.Fatalf("%s: %v", k.secret, err)
		}
		context := raw.Contexts[raw.CurrentContext]
		if context == nil {
			t.Fatalf("%s has no current context", k.secret)
		}
		clusterInfo, user := raw.Clusters[context.Cluster], raw.AuthInfos[context.AuthInfo]
		server := "https://dev-kube-apiserver:443"
		if k.embed {
			server = "https://dev-kube-apiserver." + ns + ".svc:443"
		}
		if clusterInfo.Server != server || context.AuthInfo != k.user {
			t.Errorf("%s dials %s as %s, want %s as %s", k.secret, clusterInfo.Server, context.AuthInfo, server, k.user)
		}
		if k.embed {
			if !bytes.Equal(clusterInfo.CertificateAuthorityData, clusterPEM) || user.ClientCertificateData == nil || user.ClientKeyData == nil {
				t.Errorf("%s does not embed its certificates", k.secret)
			}
			continue
		}
		if clusterInfo.CertificateAuthority != lodiav1alpha1.CACertKey || user.ClientCertificate != lodiav1alpha1.TLSCertKey || user.ClientKey != lodiav1alpha1.TLSPrivateKeyKey {
			t.Errorf("%s references %s, %s, %s", k.secret, clusterInfo.CertificateAuthority, user.ClientCertificate, user.ClientKey)
		}
		if !bytes.Equal(s.Data[lodiav1alpha1.CACertKey], clusterPEM) {
			t.Errorf("%s: ca.crt is not the cluster CA", k.secret)
		}
	}
}

func TestNoSecretButTheCAKeysAndTheKubeletSignerHoldsACAKey(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-cakeys")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)

	var caKeys []crypto.PublicKey
	for _, s := range secrets {
		for _, block := range pemBlocks(t, s) {
			if block.Type != "CERTIFICATE" {
				continue
			}
			c, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			if c.IsCA {
				caKeys = append(caKeys, c.PublicKey)
			}
		}
	}
	if len(caKeys) == 0 {
		t.Fatal("no CA certificate found")
	}
	keys := 0
	for _, name := range slices.Sorted(maps.Keys(secrets)) {
		allowed := strings.Contains(name, "-cakey-") || strings.HasSuffix(name, "-kubelet-signer")
		for _, block := range pemBlocks(t, secrets[name]) {
			if block.Type != "PRIVATE KEY" {
				continue
			}
			keys++
			key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			public := key.(crypto.Signer).Public().(interface{ Equal(crypto.PublicKey) bool })
			isCA := slices.ContainsFunc(caKeys, public.Equal)
			if isCA && !allowed {
				t.Errorf("%s holds the private key of a CA", name)
			}
			if !isCA && allowed {
				t.Errorf("%s holds a key that is no CA's", name)
			}
		}
	}
	if keys < 20 {
		t.Errorf("found %d private keys, expected one per CA, leaf and kubeconfig", keys)
	}
}

func TestAnUnchangedControlPlaneWritesNothing(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-unchanged")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	before, cpBefore := resourceVersions(t, cp)
	if len(before) != len(secretTable(cp.Name)) {
		t.Fatalf("%d Secrets after the first run, want %d", len(before), len(secretTable(cp.Name)))
	}
	reconcile(t, r, cp)
	after, cpAfter := resourceVersions(t, cp)
	for _, name := range slices.Sorted(maps.Keys(before)) {
		if before[name] != after[name] {
			t.Errorf("%s moved from resourceVersion %s to %s", name, before[name], after[name])
		}
	}
	if len(after) != len(before) {
		t.Errorf("%d Secrets after the second run, want %d", len(after), len(before))
	}
	if cpBefore != cpAfter {
		t.Errorf("the ControlPlane moved from resourceVersion %s to %s", cpBefore, cpAfter)
	}
}

func TestAMovedEndpointReissuesExactlyWhatNamesIt(t *testing.T) {
	r := newReconciler(time.Hour)
	cp := discoveredControlPlane(t, "pki-endpoint")
	publishDiscovered(t, cp, endpointHost)
	reconcile(t, r, cp)
	before, _ := resourceVersions(t, cp)

	const moved = "203.0.113.11"
	publishDiscovered(t, cp, moved)
	reconcile(t, r, cp)
	after, _ := resourceVersions(t, cp)
	var changed []string
	for _, name := range slices.Sorted(maps.Keys(after)) {
		if before[name] != after[name] {
			changed = append(changed, name)
		}
	}
	if want := []string{"dev-apiserver-serving", "dev-konnectivity-server"}; !slices.Equal(changed, want) {
		t.Errorf("a moved endpoint changed %v, want exactly %v", changed, want)
	}
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-apiserver-serving", "dev-konnectivity-server"} {
		if c := parseTLS(t, secrets[name]); !slices.ContainsFunc(c.Cert.IPAddresses, func(ip net.IP) bool { return ip.String() == moved }) {
			t.Errorf("%s does not name %s", name, moved)
		}
	}
}

func TestLeavesRenewAtTwoThirdsOfTheirLifetime(t *testing.T) {
	t.Parallel()
	const lifetime = 9 * time.Second
	r := newReconciler(lifetime)
	cp := controlPlane(t, "pki-renewal")
	publishEndpoint(t, cp)
	result := reconcile(t, r, cp)
	if result.RequeueAfter <= 0 || result.RequeueAfter > lifetime*2/3 || result.RequeueAfter%time.Second != 0 {
		t.Errorf("requeue after %s, want whole seconds within two thirds of %s", result.RequeueAfter, lifetime)
	}
	before := secretsOf(t, cp)
	serving, signer := parseTLS(t, before["dev-apiserver-serving"]), parseTLS(t, before["dev-kubelet-signer"])
	issued := serving.Cert.NotBefore.Add(certs.Backdate)
	if due := certs.RenewalTime(serving.Cert); due.Sub(issued) < lifetime/2 || due.Sub(issued) > lifetime*3/4 {
		t.Errorf("renewal %s after issuance for a lifetime of %s", due.Sub(issued), lifetime)
	}
	time.Sleep(time.Until(certs.RenewalTime(serving.Cert)) + 500*time.Millisecond)

	reconcile(t, r, cp)
	backdate(t, cp, time.Second)
	reconcile(t, r, cp)
	after := secretsOf(t, cp)
	for name, s := range after {
		prev := before[name]
		generation := etcdGeneration(name) > 0
		unchanged := strings.Contains(name, "-cakey-") && name != "dev-cakey-kubeconfig-requests" || generation ||
			slices.Contains([]string{"dev-ca-bundle", "dev-front-proxy-ca", "dev-etcd-ca", "dev-sa-keys", "dev-encryption-config"}, name)
		switch {
		case prev == nil:
			if !generation {
				t.Errorf("%s appeared at a leaf renewal", name)
			}
		case name == "dev-client-ca":
		case unchanged:
			if !maps.EqualFunc(prev.Data, s.Data, bytes.Equal) {
				t.Errorf("%s changed at a leaf renewal", name)
			}
		default:
			if maps.EqualFunc(prev.Data, s.Data, bytes.Equal) {
				t.Errorf("%s was not re-issued", name)
			}
		}
	}
	renewed := parseTLS(t, after["dev-apiserver-serving"])
	if renewed.Cert.SerialNumber.Cmp(serving.Cert.SerialNumber) == 0 || !renewed.Cert.NotAfter.After(serving.Cert.NotAfter) {
		t.Error("the serving certificate was not re-issued")
	}
	newSigner := parseTLS(t, after["dev-kubelet-signer"]).Cert
	if newSigner.Equal(signer.Cert) || newSigner.Subject.String() == signer.Cert.Subject.String() {
		t.Fatalf("the kubelet signer was not re-issued under a new subject: %s", newSigner.Subject)
	}
	clientCA := parseTLS(t, after["dev-cakey-client"]).Cert
	requests, newRequests := parseTLS(t, before["dev-cakey-kubeconfig-requests"]).Cert, parseTLS(t, after["dev-cakey-kubeconfig-requests"]).Cert
	if newRequests.Subject.String() == requests.Subject.String() {
		t.Fatalf("the request CA was not re-issued under a new subject: %s", newRequests.Subject)
	}
	want, err := certs.Bundle(clientCA, newSigner, signer.Cert, newRequests, requests)
	if err != nil {
		t.Fatal(err)
	}
	if got := secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey]; !bytes.Equal(got, want) {
		bundle, _ := certs.ParseCerts(got)
		t.Errorf("the client CA bundle holds %v, want the client CA, the new signer and request CA and the old ones", subjects(bundle))
	}
}

func TestEtcdCertificatesRenewAsGenerations(t *testing.T) {
	t.Parallel()
	const lifetime = 9 * time.Second
	r := newReconciler(lifetime)
	cp := controlPlane(t, "pki-etcd")
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1)
	server := parseTLS(t, secretsOf(t, cp)["dev-etcd-server-1"])
	time.Sleep(time.Until(certs.RenewalTime(server.Cert)) + 500*time.Millisecond)

	reconcile(t, r, cp)
	backdate(t, cp, time.Second)
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1, 2)
	server = parseTLS(t, secretsOf(t, cp)["dev-etcd-server-2"])
	time.Sleep(time.Until(certs.RenewalTime(server.Cert)) + 500*time.Millisecond)

	reconcile(t, r, cp)
	expectGenerations(t, cp, 2, 3)
}

func TestAnIncompleteEtcdGenerationIsReplacedNotRepaired(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-etcd-incomplete")
	reconcile(t, r, cp)
	expectGenerations(t, cp, 1)

	held := secretsOf(t, cp)["dev-etcd-server-1"]
	held.Finalizers = append(held.Finalizers, "druid.gardener.cloud/etcd-druid")
	if err := k8s.Update(ctx, held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, held); err != nil {
		t.Fatal(err)
	}
	held = secretsOf(t, cp)["dev-etcd-server-1"]
	if held == nil || held.DeletionTimestamp == nil {
		t.Fatal("the finalizer did not hold the member")
	}
	reconcile(t, r, cp)
	secrets := secretsOf(t, cp)
	terminating := secrets["dev-etcd-server-1"]
	if terminating == nil || terminating.ResourceVersion != held.ResourceVersion {
		t.Fatal("the member being deleted was touched instead of leaving generation 1 behind")
	}
	for _, role := range []string{"ca", "server", "client", "peer", "backup-restore"} {
		if secrets["dev-etcd-"+role+"-2"] == nil {
			t.Errorf("generation 2 lacks %s", role)
		}
		if role != "server" && secrets["dev-etcd-"+role+"-1"] != nil {
			t.Errorf("the incomplete generation 1 still holds %s", role)
		}
	}
	terminating.Finalizers = nil
	if err := k8s.Update(ctx, terminating); err != nil {
		t.Fatal(err)
	}
	expectGenerations(t, cp, 2)

	if err := k8s.Delete(ctx, secrets["dev-etcd-client-2"]); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	if secretsOf(t, cp)["dev-etcd-client-2"] != nil {
		t.Error("the missing member of generation 2 was re-issued in place")
	}
	expectGenerations(t, cp, 3)
}

func TestALostCAIsNeverReplaced(t *testing.T) {
	ctx := t.Context()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-lost-ca")
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	before, _ := resourceVersions(t, cp)

	for _, name := range []string{"dev-cakey-cluster", "dev-cakey-etcd"} {
		if err := k8s.Delete(ctx, secretsOf(t, cp)[name]); err != nil {
			t.Fatal(err)
		}
	}
	reconcile(t, r, cp)
	c := certificatesReady(t, cp)
	if c.Reason != lodiav1alpha1.ReasonCAMissing || !strings.Contains(c.Message, "cluster, etcd") || strings.Contains(c.Message, "are gone") {
		t.Fatalf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}
	after, _ := resourceVersions(t, cp)
	for _, name := range []string{"dev-cakey-cluster", "dev-cakey-etcd"} {
		if _, replaced := after[name]; replaced {
			t.Errorf("the lost CA %s was replaced", name)
		}
	}
	for name, version := range after {
		if before[name] != version {
			t.Errorf("%s was written while the cluster and etcd CAs are lost", name)
		}
	}

	corrupt := secretOf(t, cp, "dev-cakey-client")
	corrupt.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("not a key")
	if err := k8s.Update(ctx, corrupt); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	c = certificatesReady(t, cp)
	if c.Reason != lodiav1alpha1.ReasonCAMissing || !strings.Contains(c.Message, "cluster, client, etcd") {
		t.Fatalf("CertificatesReady is %s: %s", c.Reason, c.Message)
	}
	if !bytes.Equal(secretOf(t, cp, "dev-cakey-client").Data[lodiav1alpha1.TLSPrivateKeyKey], []byte("not a key")) {
		t.Fatal("the unreadable client CA key was overwritten")
	}
	_, versionBefore := resourceVersions(t, cp)
	reconcile(t, r, cp)
	if _, versionAfter := resourceVersions(t, cp); versionAfter != versionBefore {
		t.Errorf("the status was rewritten by a run that changed nothing: %s to %s", versionBefore, versionAfter)
	}
}

type beforeApply struct {
	client.Client
	do func(*corev1.Secret) error
}

func (c beforeApply) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if s, ok := obj.(*corev1.Secret); ok {
		if err := c.do(s); err != nil {
			return err
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c beforeApply) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if s, ok := obj.(*corev1.Secret); ok {
		if err := c.do(s); err != nil {
			return err
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

type failingApply struct {
	client.Client
	secret string
}

func (c failingApply) refuse(s *corev1.Secret) error {
	if s.Name == c.secret {
		return errors.New("the API server refused the apply")
	}
	return nil
}

func (c failingApply) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return beforeApply{c.Client, c.refuse}.Create(ctx, obj, opts...)
}

func (c failingApply) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return beforeApply{c.Client, c.refuse}.Patch(ctx, obj, patch, opts...)
}

func replaceSecret(t *testing.T, s *corev1.Secret, content map[string][]byte) {
	t.Helper()
	if err := k8s.Delete(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	fresh := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace, Labels: s.Labels, OwnerReferences: s.OwnerReferences},
		Type:       s.Type,
		Data:       content,
		Immutable:  new(true),
	}
	if err := k8s.Create(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

type reads struct{ gotten, listed []client.Object }

type notedReader struct {
	client.Reader
	*reads
}

func (n notedReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := n.Reader.Get(ctx, key, obj, opts...)
	if err == nil {
		n.gotten = append(n.gotten, obj.DeepCopyObject().(client.Object))
	}
	return err
}

func (n notedReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := n.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	return meta.EachListItem(list, func(obj runtime.Object) error {
		n.listed = append(n.listed, obj.DeepCopyObject().(client.Object))
		return nil
	})
}

type notedClient struct {
	client.Client
	noted notedReader
}

func (n notedClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return n.noted.Get(ctx, key, obj, opts...)
}

func (n notedClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return n.noted.List(ctx, list, opts...)
}

func answer(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane, seen pki.Seen, memory *pki.Memory) *pki.Answered {
	t.Helper()
	read, noting := &reads{}, *r
	noting.Client = notedClient{Client: r.Client, noted: notedReader{Reader: r.Client, reads: read}}
	noting.Reader = notedReader{Reader: r.Reader, reads: read}
	answered := noting.Answer(t.Context(), cp, cp.Status.Endpoint, seen, memory)
	if answered.Err != nil {
		return answered
	}
	for _, each := range []struct {
		objects []client.Object
		listed  bool
	}{{read.gotten, false}, {read.listed, true}} {
		for _, obj := range each.objects {
			if memory.LeavesOut(obj, each.listed) {
				t.Errorf("a run read %T %s, which its digest leaves out", obj, obj.GetName())
			}
		}
	}
	return answered
}

func run(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) *pki.Answered {
	t.Helper()
	return answer(t, r, cp, seenOf(t, cp), &pki.Memory{})
}

func seenOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) pki.Seen {
	t.Helper()
	secrets := labelledSecrets(t, cp)
	hasEtcd := slices.ContainsFunc(secrets, func(s metav1.PartialObjectMetadata) bool {
		return etcdGeneration(s.Name) > 0 && metav1.IsControlledBy(&s, cp)
	})
	return pki.Seen{Secrets: secrets, NoEtcdYet: !hasEtcd}
}

func labelledSecrets(t *testing.T, cp *lodiav1alpha1.ControlPlane) []metav1.PartialObjectMetadata {
	t.Helper()
	secrets := &metav1.PartialObjectMetadataList{}
	secrets.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
	if err := k8s.List(t.Context(), secrets, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name}); err != nil {
		t.Fatal(err)
	}
	return secrets.Items
}

func attempt(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) (ctrl.Result, error) {
	t.Helper()
	return attemptOver(t, r, freshControlPlane(t, cp))
}

func attemptOver(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) (result ctrl.Result, err error) {
	t.Helper()
	defer consistency.ComeBack(&result, &err)
	answered := run(t, r, cp)
	if err := errors.Join(answered.Err, lay(t, r, cp, answered)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: answered.Again}, nil
}

func lay(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane, answered *pki.Answered) error {
	t.Helper()
	_, err := statuswrite.Write(t.Context(), statuswrite.Writer{Client: controller, Manager: contract.BuilderFieldManager, Events: r.Events}, cp, answered.Lay)
	return client.IgnoreNotFound(err)
}

func attemptSeeing(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane, seen pki.Seen) *pki.Answered {
	t.Helper()
	fresh := freshControlPlane(t, cp)
	answered := answer(t, r, fresh, seen, &pki.Memory{})
	if err := errors.Join(answered.Err, lay(t, r, fresh, answered)); err != nil {
		t.Fatal(err)
	}
	return answered
}

func reconcileFails(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if _, err := attempt(t, r, cp); err == nil {
		t.Fatal("the run succeeded although an apply failed")
	}
}

func reconcileOvertaken(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if result, err := attempt(t, r, cp); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Fatalf("a run whose write another one overtook returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
}

func expectGenerations(t *testing.T, cp *lodiav1alpha1.ControlPlane, want ...int) {
	t.Helper()
	got := map[int][]string{}
	for name, s := range secretsOf(t, cp) {
		if g := etcdGeneration(name); g > 0 {
			got[g] = append(got[g], name)
			if !immutable(s) {
				t.Errorf("%s is not immutable", name)
			}
		}
	}
	if generations := slices.Sorted(maps.Keys(got)); !slices.Equal(generations, want) {
		t.Fatalf("etcd generations %v, want %v", generations, want)
	}
	for _, g := range want {
		var names []string
		for _, role := range []string{"backup-restore", "ca", "client", "peer", "server"} {
			names = append(names, "dev-etcd-"+role+"-"+strconv.Itoa(g))
		}
		if slices.Sort(got[g]); !slices.Equal(got[g], names) {
			t.Errorf("generation %d holds %v, want %v", g, got[g], names)
		}
	}
}

func etcdGeneration(name string) int {
	_, g, _ := contract.ParseEtcdCertificateSecretName("dev", name)
	return g
}

type secretRow struct {
	name      string
	typ       corev1.SecretType
	keys      []string
	immutable bool
}

func secretTable(cp string) []secretRow {
	tls := []string{lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey}
	files := []string{lodiav1alpha1.CACertKey, lodiav1alpha1.KubeconfigKey, lodiav1alpha1.TLSCertKey, lodiav1alpha1.TLSPrivateKeyKey}
	rows := []secretRow{
		{cp + "-cakey-cluster", corev1.SecretTypeTLS, tls, false},
		{cp + "-cakey-client", corev1.SecretTypeTLS, tls, false},
		{cp + "-cakey-front-proxy", corev1.SecretTypeTLS, tls, false},
		{cp + "-cakey-etcd", corev1.SecretTypeTLS, tls, false},
		{cp + "-cakey-kubeconfig-requests", corev1.SecretTypeTLS, tls, false},
		{cp + "-ca-bundle", corev1.SecretTypeOpaque, []string{lodiav1alpha1.CACertKey}, false},
		{cp + "-client-ca", corev1.SecretTypeOpaque, []string{lodiav1alpha1.CACertKey}, false},
		{cp + "-kubelet-signer", corev1.SecretTypeTLS, tls, false},
		{cp + "-apiserver-serving", corev1.SecretTypeTLS, tls, false},
		{cp + "-apiserver-kubelet-client", corev1.SecretTypeTLS, tls, false},
		{cp + "-front-proxy-ca", corev1.SecretTypeOpaque, []string{lodiav1alpha1.CACertKey}, false},
		{cp + "-front-proxy-client", corev1.SecretTypeTLS, tls, false},
		{cp + "-etcd-ca", corev1.SecretTypeOpaque, []string{lodiav1alpha1.CACertKey}, false},
		{cp + "-apiserver-etcd-client", corev1.SecretTypeTLS, tls, false},
		{cp + "-konnectivity-server", corev1.SecretTypeTLS, tls, false},
		{cp + "-konnectivity-kubeconfig", corev1.SecretTypeOpaque, files, false},
		{cp + "-controller-manager-kubeconfig", corev1.SecretTypeOpaque, files, false},
		{cp + "-scheduler-kubeconfig", corev1.SecretTypeOpaque, files, false},
		{cp + "-lodia-kubeconfig", corev1.SecretTypeOpaque, []string{lodiav1alpha1.KubeconfigKey}, false},
		{cp + "-sa-keys", corev1.SecretTypeOpaque, []string{lodiav1alpha1.SigningKeyKey}, false},
		{cp + "-encryption-config", corev1.SecretTypeOpaque, []string{lodiav1alpha1.EncryptionConfigKey}, false},
	}
	rows = append(rows, secretRow{cp + "-etcd-ca-1", corev1.SecretTypeOpaque, []string{lodiav1alpha1.CACertKey}, true})
	for _, role := range []string{"server", "client", "peer", "backup-restore"} {
		rows = append(rows, secretRow{cp + "-etcd-" + role + "-1", corev1.SecretTypeTLS, tls, true})
	}
	return rows
}

func immutable(s *corev1.Secret) bool {
	return s.Immutable != nil && *s.Immutable
}

func newReconciler(leafLifetime time.Duration) *pki.Part {
	return &pki.Part{Client: controller, Reader: apiReader, LeafLifetime: leafLifetime, CALifetime: 24 * time.Hour, Clock: clock.RealClock{}}
}

func controlPlane(t *testing.T, namespace string, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return controlPlaneAt(t, namespace, lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: endpointHost}}, append(change, withCertSAN)...)
}

func discoveredControlPlane(t *testing.T, namespace string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return controlPlaneAt(t, namespace, lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}}, withCertSAN)
}

func withCertSAN(spec *lodiav1alpha1.ControlPlaneSpec) {
	if spec.APIServer == nil {
		spec.APIServer = &lodiav1alpha1.APIServer{}
	}
	spec.APIServer.CertSANs = []lodiav1alpha1.Hostname{certSAN}
}

func controlPlaneAt(t *testing.T, namespace string, endpoint lodiav1alpha1.Endpoint, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	if err := client.IgnoreAlreadyExists(k8s.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: namespace},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.38.1",
			Endpoint:   endpoint,
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	for _, c := range change {
		c(&cp.Spec)
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func reconcile(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) ctrl.Result {
	t.Helper()
	initialRequests := &corev1.Secret{}
	if err := client.IgnoreNotFound(k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-cakey-kubeconfig-requests"}, initialRequests)); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	before := secretsOf(t, cp)
	status := freshControlPlane(t, cp).ResourceVersion
	result := reconcileOnce(t, r, cp)
	after := secretsOf(t, cp)
	for name := range before {
		if after[name] == nil {
			t.Errorf("the run after the first deleted %s", name)
		}
	}
	for name, s := range after {
		if name != cp.Name+"-client-ca" && (before[name] == nil || before[name].ResourceVersion != s.ResourceVersion) {
			t.Errorf("the run after the first wrote %s", name)
		}
	}
	if b, a := before[cp.Name+"-client-ca"], after[cp.Name+"-client-ca"]; b != nil && a != nil && b.ResourceVersion != a.ResourceVersion {
		was, _ := certs.ParseCerts(b.Data[lodiav1alpha1.CACertKey])
		is, _ := certs.ParseCerts(a.Data[lodiav1alpha1.CACertKey])
		var stored []*x509.Certificate
		if requests := after[cp.Name+"-cakey-kubeconfig-requests"]; requests == nil || !bytes.Equal(initialRequests.Data[lodiav1alpha1.TLSCertKey], requests.Data[lodiav1alpha1.TLSCertKey]) {
			stored = append(stored, parseTLS(t, requests).Cert)
		}
		for _, c := range is {
			if !containsCert(was, c) && !containsCert(stored, c) {
				t.Errorf("the run after the first added %s to the client CA bundle", c.Subject.CommonName)
			}
		}
		for _, c := range was {
			if !containsCert(is, c) && !strings.HasPrefix(c.Subject.CommonName, "kubeconfig-requests-ca@") && time.Now().Before(c.NotAfter) {
				t.Errorf("the run after the first dropped %s from the client CA bundle", c.Subject.CommonName)
			}
		}
	}
	if freshControlPlane(t, cp).ResourceVersion != status {
		t.Error("the run after the first wrote the ControlPlane")
	}
	return result
}

func reconcileOnce(t *testing.T, r *pki.Part, cp *lodiav1alpha1.ControlPlane) ctrl.Result {
	t.Helper()
	result, err := attempt(t, r, cp)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func applyStatus(t *testing.T, cp *lodiav1alpha1.ControlPlane, status map[string]any) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     status,
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(contract.BuilderFieldManager), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func TestAGatewayControlPlaneWaitsForItsEndpoint(t *testing.T) {
	cp := controlPlaneAt(t, "pki-gateway", gatewayEndpoint())
	reconcile(t, newReconciler(time.Hour), cp)
	expectCertificatesReady(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-apiserver-serving", "dev-konnectivity-server", "dev-tunnel-serving"} {
		if secrets[name] != nil {
			t.Errorf("%s issued from spec.endpoint.gateway before status.endpoint", name)
		}
	}
	for _, name := range []string{"dev-cakey-tunnel", "dev-tunnel-ca", "dev-tunnel-client"} {
		if secrets[name] == nil {
			t.Errorf("%s not issued while waiting for the endpoint", name)
		}
	}
}

func publishEndpoint(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	applyStatus(t, cp, map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": endpointHost, "port": int64(endpointPort)},
		"konnectivity": map[string]any{"host": endpointHost, "port": int64(8132)},
		"inCluster":    map[string]any{"host": endpointHost, "port": int64(endpointPort)},
	}})
}

func publishDiscovered(t *testing.T, cp *lodiav1alpha1.ControlPlane, host string) {
	t.Helper()
	applyStatus(t, cp, map[string]any{"endpoint": map[string]any{
		"apiServer":    map[string]any{"host": host, "port": int64(endpointPort)},
		"konnectivity": map[string]any{"host": host, "port": int64(8132)},
		"inCluster":    map[string]any{"host": lodiav1alpha1.DefaultAdvertiseAddress, "port": int64(6443)},
	}})
}

func certificatesReady(t *testing.T, cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady)
}

func expectCertificatesReady(t *testing.T, cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason string) {
	t.Helper()
	c := certificatesReady(t, cp)
	if c == nil {
		t.Fatal("no CertificatesReady condition")
	}
	if c.Status != status || c.Reason != reason {
		t.Fatalf("CertificatesReady is %s %s (%s), want %s %s", c.Status, c.Reason, c.Message, status, reason)
	}
	if c.ObservedGeneration != cp.Generation {
		t.Errorf("CertificatesReady observed generation %d, want %d", c.ObservedGeneration, cp.Generation)
	}
}

func secretsOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]*corev1.Secret {
	t.Helper()
	var list corev1.SecretList
	if err := k8s.List(t.Context(), &list, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name}); err != nil {
		t.Fatal(err)
	}
	out := make(map[string]*corev1.Secret, len(list.Items))
	for i := range list.Items {
		out[list.Items[i].Name] = &list.Items[i]
	}
	return out
}

func secretOf(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string) *corev1.Secret {
	t.Helper()
	s := secretsOf(t, cp)[name]
	if s == nil {
		t.Fatalf("no Secret %s", name)
	}
	return s
}

func resourceVersions(t *testing.T, cp *lodiav1alpha1.ControlPlane) (map[string]string, string) {
	t.Helper()
	versions := map[string]string{}
	for name, s := range secretsOf(t, cp) {
		versions[name] = s.ResourceVersion
	}
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return versions, fresh.ResourceVersion
}

func parseTLS(t *testing.T, s *corev1.Secret) *certs.Certificate {
	t.Helper()
	if s == nil {
		t.Fatal("no Secret")
	}
	c, err := certs.Parse(s.Data[lodiav1alpha1.TLSCertKey], s.Data[lodiav1alpha1.TLSPrivateKeyKey])
	if err != nil {
		t.Fatalf("%s: %v", s.Name, err)
	}
	return c
}

func leafOf(t *testing.T, s *corev1.Secret) *certs.Certificate {
	t.Helper()
	if s == nil {
		t.Fatal("no Secret")
	}
	if s.Data[lodiav1alpha1.TLSCertKey] != nil {
		return parseTLS(t, s)
	}
	cert, key, err := certs.Embedded(s.Data[lodiav1alpha1.KubeconfigKey])
	if err != nil {
		t.Fatalf("%s: %v", s.Name, err)
	}
	c, err := certs.Parse(cert, key)
	if err != nil {
		t.Fatalf("%s: %v", s.Name, err)
	}
	return c
}

func pemBlocks(t *testing.T, s *corev1.Secret) []*pem.Block {
	t.Helper()
	var raw [][]byte
	for key, value := range s.Data {
		if key != lodiav1alpha1.KubeconfigKey {
			raw = append(raw, value)
			continue
		}
		kubeconfig, err := clientcmd.Load(value)
		if err != nil {
			t.Fatalf("%s: %v", s.Name, err)
		}
		for _, c := range kubeconfig.Clusters {
			raw = append(raw, c.CertificateAuthorityData)
		}
		for _, u := range kubeconfig.AuthInfos {
			raw = append(raw, u.ClientCertificateData, u.ClientKeyData)
		}
	}
	var blocks []*pem.Block
	for _, data := range raw {
		for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
			blocks = append(blocks, block)
		}
	}
	return blocks
}

func subjects(list []*x509.Certificate) []string {
	var out []string
	for _, c := range list {
		out = append(out, c.Subject.CommonName)
	}
	return out
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not true after %s", timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
