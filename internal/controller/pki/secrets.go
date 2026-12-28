// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/apiserver"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/apiserver/pkg/apis/apiserver/validation"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/restore"
)

// The CAs, by the suffix of their <cp>-cakey-<ca> Secret.
const (
	clusterCA    = "cluster"
	clientCA     = "client"
	frontProxyCA = "front-proxy"
	etcdCA       = "etcd"
	requestCA    = "kubeconfig-requests"
	tunnelCA     = "tunnel"
)

// kubeletSignerNext holds a kubelet signer that PKI has staged, which no component mounts.
const kubeletSignerNext = "kubelet-signer-next"

// replacedKey holds, beside a signer or a CA, those that it replaced and that the client CA bundle still keeps.
// A lost bundle is written again from it (docs/decisions/lost-keys-are-put-back.md).
const replacedKey = "replaced.crt"

type caBundle struct {
	ca     string
	bundle lodiav1alpha1.Secret
}

func caBundles(cp *lodiav1alpha1.ControlPlane) []caBundle {
	bundles := []caBundle{
		{clusterCA, lodiav1alpha1.CABundleSecret},
		{clientCA, lodiav1alpha1.ClientCASecret},
		{frontProxyCA, lodiav1alpha1.FrontProxyCASecret},
		{etcdCA, lodiav1alpha1.EtcdCASecret},
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		bundles = append(bundles, caBundle{tunnelCA, lodiav1alpha1.TunnelCASecret})
	}
	return bundles
}

// written are the Secrets of every ControlPlane beside its CA keys, but for the etcd generations and the tunnel's.
var written = []lodiav1alpha1.Secret{
	lodiav1alpha1.CABundleSecret, lodiav1alpha1.ClientCASecret, lodiav1alpha1.FrontProxyCASecret, lodiav1alpha1.EtcdCASecret,
	lodiav1alpha1.KubeletSignerSecret, lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.APIServerKubeletClientSecret, lodiav1alpha1.APIServerEtcdClientSecret,
	lodiav1alpha1.FrontProxyClientSecret, lodiav1alpha1.KonnectivityServerSecret, lodiav1alpha1.KonnectivityKubeconfigSecret,
	lodiav1alpha1.ControllerManagerKubeconfigSecret, lodiav1alpha1.SchedulerKubeconfigSecret, lodiav1alpha1.LodiaKubeconfigSecret,
	lodiav1alpha1.ServiceAccountKeysSecret, lodiav1alpha1.EncryptionConfigSecret,
}

// timed are the Secrets that carry a time for which a component restarts
// (docs/decisions/trust-ends-with-a-restart.md).
// The client CA bundle gets a new one as reduces says, and each other with every change.
var timed = []lodiav1alpha1.Secret{lodiav1alpha1.ClientCASecret, lodiav1alpha1.EtcdCASecret, lodiav1alpha1.CABundleSecret, lodiav1alpha1.KonnectivityServerSecret}

func names(gateway bool) []string {
	names := []string{"cakey-cluster", string(contract.ClientCAKeySecret), clientCANext, "cakey-front-proxy", "cakey-etcd", "cakey-kubeconfig-requests", kubeletSignerNext}
	for _, s := range written {
		names = append(names, string(s))
	}
	if gateway {
		names = append(names, "cakey-"+tunnelCA, string(lodiav1alpha1.TunnelCASecret), string(lodiav1alpha1.TunnelServingSecret), string(lodiav1alpha1.TunnelClientSecret))
	}
	return names
}

const (
	// An RSA key, since OIDC makes RS256 mandatory: every federation partner accepts it.
	serviceAccountKeyBits = 2048
	encryptionKeyBytes    = 32

	providerIdentity  lodiav1alpha1.EncryptionProvider = "identity"
	providerSecretbox lodiav1alpha1.EncryptionProvider = "secretbox"
	providerAESCBC    lodiav1alpha1.EncryptionProvider = "aescbc"

	// backupUIDLabel says on a restore's encryption configuration whose keys it holds.
	backupUIDLabel = "lodia.io/backup-uid"

	// The most that the client CA bundle keeps of those replaced, beside one that can be used
	// (docs/decisions/lost-keys-are-put-back.md).
	requestCAPredecessors = 10
	// signerPredecessors counts keys: an old signer and its certificate under the new client CA are one.
	signerPredecessors = 10
)

var (
	serverAuth       = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	clientAuth       = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	serverClientAuth = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
)

type tenant struct {
	cp *lodiav1alpha1.ControlPlane
	// backup is the one of spec.restoreFrom, and empty without one.
	backup *lodiav1alpha1.Backup
	// labelled are the versions of the Secrets under PKI's names with the ControlPlane's label, another owner's too, as the run has read them.
	labelled map[string]version
	// existing are PKI's Secrets as the run read them, with what it has written since.
	// In foreign are another owner's, and in unadopted those that a restore finds and does not adopt.
	existing    map[string]*corev1.Secret
	foreign     []foreign
	unadopted   []string
	generations map[int]bool
	now         time.Time
	wake        time.Time
	// templateTime is the newest time in the pod templates, and newTime what the run gives to each of timed that needs a new one.
	templateTime, newTime time.Time
	// Of caBundles, cas are those that can sign, and caCerts those that a Secret holds with their key, an expired one, too.
	// The request CA is in neither.
	cas        map[string]*certs.Certificate
	caCerts    map[string]*x509.Certificate
	missingCAs []string
	expiredCAs []string
	unreadable []string
	// bareCAs have lost both key and bundle, while etcd generation bareGeneration shows that the tenant had them.
	bareCAs          []caBundle
	bareGeneration   int
	backupProviders  []apiserverv1.ProviderConfiguration
	backupUID        types.UID
	waitingForBackup string
	restoreFailed    string
	// gated is a restore that waits for its Backup's keys.
	gated            bool
	apiServerHost    string
	konnectivityHost string
	tunnelHost       string
	// requests is the request CA the run writes at its end.
	requests *certs.Certificate
	// next is the staged signer after the run, which promote moves into <cp>-kubelet-signer.
	// With signerLost the one there cannot sign, and promotion is the time of the move, if the run knows it.
	next       *certs.Certificate
	promote    bool
	signerLost bool
	promotion  time.Time
	// What the run records under replacedKey.
	replacedSigners, replacedRequestCAs []*x509.Certificate
	// signerWithoutBundle says that a tenant that has run has lost both its kubelet signer and its client CA bundle.
	signerWithoutBundle bool
	// bundleFound says that the run has found the client CA bundle, and not that it wrote it again.
	clientRotation, requestRotation rotation
	bundleFound                     bool
	// After writeErr the run writes no more Secrets. Only a late write that failed stops no other late one (issue).
	// What it had to change and did not write is pending.
	writeErr error
	pending  []string
}

type foreign struct {
	name  string
	owner metav1.OwnerReference
}

func newTenant(cp *lodiav1alpha1.ControlPlane, now time.Time) *tenant {
	t := &tenant{cp: cp, backup: &lodiav1alpha1.Backup{}, labelled: map[string]version{}, existing: map[string]*corev1.Secret{}, generations: map[int]bool{}, now: now, cas: map[string]*certs.Certificate{}, caCerts: map[string]*x509.Certificate{}}
	e := cp.Status.Endpoint
	t.apiServerHost, t.konnectivityHost = e.APIServer.Host, e.Konnectivity.Host
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		t.tunnelHost = e.Tunnel.Host
	}
	return t
}

func (t *tenant) name(suffix string) string {
	return t.cp.Name + "-" + suffix
}

// Reserved says whether a Secret's name is one of the part's for the ControlPlane, in whatever mode, since the Secret does not say that.
func Reserved(controlPlane, name string) bool {
	_, ok := reserved(controlPlane, name, true)
	return ok
}

// reserved says whether name is one of PKI's, and of which etcd generation.
func reserved(controlPlane, name string, gateway bool) (int, bool) {
	suffix, ok := strings.CutPrefix(name, controlPlane+"-")
	if !ok {
		return 0, false
	}
	if slices.Contains(names(gateway), suffix) {
		return 0, true
	}
	_, g, ok := contract.ParseEtcdCertificateSecretName(controlPlane, name)
	return g, ok
}

// reserved counts the tunnel's in gateway mode alone, which never changes: elsewhere a foreign Secret under such a name is in nobody's way.
func (t *tenant) reserved(name string) (int, bool) {
	return reserved(t.cp.Name, name, t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}))
}

// read finds PKI's Secrets by name, labelled or not, and lists whole only the labelled ones, so that no list carries the data of every Secret in the namespace.
func (r *Part) read(ctx context.Context, t *tenant) error {
	ns := t.cp.Namespace
	var labelled corev1.SecretList
	if err := r.Reader.List(ctx, &labelled, client.InNamespace(ns), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: t.cp.Name}); err != nil {
		return fmt.Errorf("list the Secrets of the ControlPlane: %w", err)
	}
	all := &metav1.PartialObjectMetadataList{}
	all.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
	if err := r.Reader.List(ctx, all, client.InNamespace(ns)); err != nil {
		return fmt.Errorf("list the Secrets of the namespace: %w", err)
	}
	whole := make(map[string]*corev1.Secret, len(labelled.Items))
	for i := range labelled.Items {
		s := &labelled.Items[i]
		whole[s.Name] = s
		if _, ok := t.reserved(s.Name); ok {
			t.labelled[s.Name] = versionOf(s)
		}
	}
	for i := range all.Items {
		m := &all.Items[i]
		g, ok := t.reserved(m.Name)
		if !ok || t.held(m) {
			continue
		}
		s := whole[m.Name]
		if s == nil {
			s = &corev1.Secret{}
			if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: m.Name}, s); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return fmt.Errorf("read Secret %s: %w", m.Name, err)
			}
			if s.Labels[lodiav1alpha1.ControlPlaneLabel] == t.cp.Name {
				t.labelled[s.Name] = versionOf(s)
			}
		}
		if t.held(s) {
			continue
		}
		t.existing[s.Name] = s
		if g > 0 {
			t.generations[g] = true
		}
	}
	// Later than every time that a component may have restarted for: one from a clock that is ahead would pass for the restart that is asked for now.
	newest := t.templateTime
	for _, s := range t.existing {
		newest = later(newest, contract.RestartTime(s.Annotations))
	}
	t.newTime = later(t.now, newest.Add(time.Second))
	return nil
}

// held records what the run may not use. A restore adopts nothing (docs/decisions/restore-replaces-the-source.md).
func (t *tenant) held(obj metav1.Object) bool {
	if owner := ownership.ControlledElsewhere(obj, t.cp); owner != nil {
		t.foreign = append(t.foreign, foreign{name: obj.GetName(), owner: *owner})
		return true
	}
	if t.cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && !metav1.IsControlledBy(obj, t.cp) {
		t.unadopted = append(t.unadopted, obj.GetName())
		return true
	}
	return false
}

func (t *tenant) stamp(prefix string) string {
	return prefix + "@" + strconv.FormatInt(t.now.UnixNano(), 10)
}

func (t *tenant) wakeAt(at time.Time) {
	if at.After(t.now) && (t.wake.IsZero() || at.Before(t.wake)) {
		t.wake = at
	}
}

// renew leaves out one that ends with its CA: a new one would end then, too.
func (t *tenant) renew(c, ca *x509.Certificate) {
	if c.NotAfter.Before(ca.NotAfter) {
		t.wakeAt(certs.RenewalTime(c))
	}
}

// notAfter is the earliest end of a certificate that a Secret holds for itself.
// The CA bundles do not count, since they keep what was replaced.
func (t *tenant) notAfter() *metav1.Time {
	// No member runs an older generation once the roll has ended.
	newest := 0
	for name := range t.existing {
		if _, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name); ok && g > newest && t.etcdComplete(g) {
			newest = g
		}
	}
	var earliest *metav1.Time
	for name, s := range t.existing {
		// What is staged is mounted nowhere.
		if _, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name); ok && g != newest || name == t.name(kubeletSignerNext) || name == t.name(clientCANext) {
			continue
		}
		for _, c := range ownCertificates(s.Data) {
			if earliest == nil || c.NotAfter.Before(earliest.Time) {
				earliest = &metav1.Time{Time: c.NotAfter}
			}
		}
	}
	return earliest
}

// ownCertificates are those that a Secret holds for itself, and none where one of them cannot be read.
func ownCertificates(data map[string][]byte) []*x509.Certificate {
	pem := data[lodiav1alpha1.TLSCertKey]
	if kubeconfig := data[lodiav1alpha1.KubeconfigKey]; pem == nil && kubeconfig != nil {
		pem, _, _ = certs.Embedded(kubeconfig)
	}
	parsed, err := certs.ParseCerts(pem)
	if err != nil {
		return nil
	}
	return parsed
}

func data(s *corev1.Secret, key string) []byte {
	if s == nil {
		return nil
	}
	return s.Data[key]
}

func isImmutable(s *corev1.Secret) bool {
	return s.Immutable != nil && *s.Immutable
}

func (t *tenant) current(c, ca *certs.Certificate, p certs.Profile) bool {
	return certs.Verify(c.Cert, ca.Cert, t.now) == nil && certs.Matches(c.Cert, p) &&
		(t.now.Before(certs.RenewalTime(c.Cert)) || !c.Cert.NotAfter.Before(ca.Cert.NotAfter))
}

func (t *tenant) leaf(certPEM, keyPEM []byte, ca *certs.Certificate, p certs.Profile, lifetime time.Duration) (*certs.Certificate, error) {
	c, err := certs.Parse(certPEM, keyPEM)
	if err != nil || !t.current(c, ca, p) {
		if c, err = ca.Issue(p, t.now, lifetime); err != nil {
			return nil, err
		}
	}
	t.renew(c.Cert, ca.Cert)
	return c, nil
}

func (r *Part) issue(ctx context.Context, t *tenant) error {
	// An etcd generation says that a tenant has every CA and key
	// (docs/decisions/lost-keys-are-put-back.md),
	// so a restore writes nothing before it has its Backup's keys.
	if t.cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && t.backupProviders == nil &&
		t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)] == nil && t.controlledEtcdGeneration() == 0 {
		t.gated = true
		return nil
	}
	for _, ca := range caBundles(t.cp) {
		if err := r.ca(ctx, t, ca.ca, ca.bundle); err != nil {
			return err
		}
	}
	cluster, cl, frontProxy, etcd, tunnel := t.cas[clusterCA], t.cas[clientCA], t.cas[frontProxyCA], t.cas[etcdCA], t.cas[tunnelCA]

	if cluster != nil {
		if err := r.bundle(ctx, t, t.secret(lodiav1alpha1.CABundleSecret), cluster.Cert); err != nil {
			return err
		}
		if err := r.tls(ctx, t, t.secret(lodiav1alpha1.APIServerKubeletClientSecret), cluster, certs.Profile{CommonName: "kube-apiserver-kubelet-client", Organizations: []string{contract.KubeletAPIAdminsGroup}, Usages: clientAuth}, r.LeafLifetime); err != nil {
			return err
		}
		if t.apiServerHost != "" {
			if err := r.tls(ctx, t, t.secret(lodiav1alpha1.APIServerServingSecret), cluster, t.servingProfile(), r.LeafLifetime); err != nil {
				return err
			}
			if err := r.tls(ctx, t, t.secret(lodiav1alpha1.KonnectivityServerSecret), cluster, t.konnectivityProfile(), r.LeafLifetime); err != nil {
				return err
			}
		}
		if t.tunnelHost != "" {
			if err := r.tls(ctx, t, t.secret(lodiav1alpha1.TunnelServingSecret), cluster, t.tunnelServingProfile(), r.LeafLifetime); err != nil {
				return err
			}
		}
	}

	if cl != nil {
		if err := r.clientCAs(ctx, t); err != nil {
			return err
		}
	} else if err := r.trustStaged(ctx, t); err != nil {
		return err
	}
	if cl != nil && cluster != nil {
		for _, k := range kubeconfigs {
			if err := r.kubeconfig(ctx, t, k); err != nil {
				return err
			}
		}
	}

	if frontProxy != nil {
		if err := r.bundle(ctx, t, t.secret(lodiav1alpha1.FrontProxyCASecret), frontProxy.Cert); err != nil {
			return err
		}
		if err := r.tls(ctx, t, t.secret(lodiav1alpha1.FrontProxyClientSecret), frontProxy, certs.Profile{CommonName: contract.FrontProxyClientCommonName, Usages: clientAuth}, r.LeafLifetime); err != nil {
			return err
		}
	}

	if etcd != nil {
		if err := r.bundle(ctx, t, t.secret(lodiav1alpha1.EtcdCASecret), etcd.Cert); err != nil {
			return err
		}
		if err := r.tls(ctx, t, t.secret(lodiav1alpha1.APIServerEtcdClientSecret), etcd, certs.Profile{CommonName: "kube-apiserver-etcd-client", Usages: clientAuth}, r.LeafLifetime); err != nil {
			return err
		}
	}

	if tunnel != nil {
		if err := r.bundle(ctx, t, t.secret(lodiav1alpha1.TunnelCASecret), tunnel.Cert); err != nil {
			return err
		}
		if err := r.tls(ctx, t, t.secret(lodiav1alpha1.TunnelClientSecret), tunnel, certs.Profile{CommonName: "tunnel-client", Usages: clientAuth}, certs.TunnelClientLifetime); err != nil {
			return err
		}
	}

	if err := r.serviceAccountKey(ctx, t); err != nil {
		return err
	}
	if err := r.encryptionConfig(ctx, t); err != nil {
		return err
	}
	// These come last, and one that fails, as on a quota, blocks none of the others.
	late := []func(context.Context, *tenant) error{r.stagedCA}
	if t.requests != nil {
		late = append(late, r.kubeletSigner, func(ctx context.Context, t *tenant) error {
			return r.applyRecording(ctx, t, t.name("cakey-"+requestCA), t.requests, t.replacedRequestCAs, t.requestRotation.held)
		})
	}
	if etcd != nil {
		// Last of all. A quota's last place goes to a single create before, and not to one of these five.
		// And a generation is the proof that the tenant has every CA and key (docs/decisions/lost-keys-are-put-back.md).
		late = append(late, r.etcd)
	}
	early := t.writeErr
	var failed []error
	for _, write := range late {
		t.writeErr = early
		if err := write(ctx, t); err != nil {
			return err
		}
		failed = append(failed, t.writeErr)
	}
	if early == nil {
		t.writeErr = errors.Join(failed...)
	}
	return nil
}

// ca makes a CA only for a tenant that has never run (docs/decisions/lost-keys-are-put-back.md).
func (r *Part) ca(ctx context.Context, t *tenant, name string, bundle lodiav1alpha1.Secret) error {
	secret := t.name("cakey-" + name)
	key, trusted := t.existing[secret], t.existing[t.secret(bundle)]
	fresh := key == nil && trusted == nil
	if g := t.controlledEtcdGeneration(); fresh && g > 0 {
		t.bareCAs, t.bareGeneration = append(t.bareCAs, caBundle{name, bundle}), g
		fresh = false
	}
	if fresh {
		lifetime := r.CALifetime
		if name == clusterCA {
			lifetime = r.TrustAnchorLifetime
		}
		c, err := certs.NewCA(t.stamp(name+"-ca"), t.now, lifetime)
		if err != nil {
			return err
		}
		t.cas[name] = c
		r.notice(t, c.Cert)
		if err := r.applyTLS(ctx, t, secret, c, false); err != nil {
			return err
		}
		if t.existing[secret] != nil {
			t.caCerts[name] = c.Cert
		}
		return nil
	}
	c := readCA(key)
	if name == clientCA {
		var err error
		if c, err = r.clientCA(ctx, t, secret, key, c); err != nil {
			return err
		}
	}
	if c == nil {
		t.missingCAs = append(t.missingCAs, name)
		return nil
	}
	t.caCerts[name] = c.Cert
	if !t.now.Before(c.Cert.NotAfter) {
		t.expiredCAs = append(t.expiredCAs, name)
		return nil
	}
	if name != clientCA {
		r.applySecret(ctx, t, secret, corev1.SecretTypeTLS, map[string][]byte{lodiav1alpha1.TLSCertKey: key.Data[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: key.Data[lodiav1alpha1.TLSPrivateKeyKey]}, nil, nil, false)
	}
	t.cas[name] = c
	r.notice(t, c.Cert)
	return nil
}

// controlledEtcdGeneration is above zero once the tenant has run.
// It counts a Secret that is being deleted, too, since etcd-druid's finalizer holds those that the Etcd names.
func (t *tenant) controlledEtcdGeneration() int {
	newest := 0
	for name, s := range t.existing {
		if _, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name); ok && g > newest && metav1.IsControlledBy(s, t.cp) {
			newest = g
		}
	}
	return newest
}

// completeEtcdGeneration is the newest one that an Etcd may name.
func (t *tenant) completeEtcdGeneration() int {
	newest := 0
	for name := range t.existing {
		_, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name)
		if ok && g > newest && t.etcdComplete(g) && !slices.ContainsFunc(contract.EtcdCertificateRoles(), func(role contract.EtcdCertificateRole) bool {
			s := t.existing[t.etcdName(role, g)]
			return s.Labels[lodiav1alpha1.ControlPlaneLabel] != t.cp.Name || !metav1.IsControlledBy(s, t.cp)
		}) {
			newest = g
		}
	}
	return newest
}

func readCA(s *corev1.Secret) *certs.Certificate {
	c, err := certs.Parse(data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey))
	if err != nil || !c.Cert.IsCA || c.Cert.CheckSignatureFrom(c.Cert) != nil {
		return nil
	}
	return c
}

func readRequestCA(s *corev1.Secret) *certs.Certificate {
	c := readCA(s)
	if c == nil {
		return nil
	}
	if _, ok := requestCAStamp(c.Cert); !ok {
		return nil
	}
	return c
}

// requestCAStamp tells a request CA by its subject, and when it was issued.
func requestCAStamp(c *x509.Certificate) (int64, bool) {
	stamp, ok := strings.CutPrefix(c.Subject.CommonName, requestCA+"-ca@")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(stamp, 10, 64)
	return n, err == nil
}

func (r *Part) notice(t *tenant, ca *x509.Certificate) {
	t.wakeAt(ca.NotAfter.Add(-r.CAExpiryNotice))
	t.wakeAt(ca.NotAfter)
}

// clientCAs writes the kubelet signer and the client CA bundle, and decides which request CA is written at the end of the run.
// The bundle takes a certificate only once its key is stored (docs/decisions/staged-credential-rotation.md).
func (r *Part) clientCAs(ctx context.Context, t *tenant) error {
	signerName := t.secret(lodiav1alpha1.KubeletSignerSecret)
	signer := t.signer(t.existing[signerName])
	rot := &t.clientRotation
	if rot.promoting {
		signer = rot.stagedSigner
	}
	bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	if trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey)); len(trusted) == 0 && signer == nil {
		// The pods still use a signer that no Secret names, so none of the three is written
		// (docs/decisions/lost-keys-are-put-back.md).
		if t.signerWithoutBundle = t.controlledEtcdGeneration() > 0; t.signerWithoutBundle {
			return nil
		}
	}
	current := signer != nil && t.current(signer, t.cas[clientCA], certs.Profile{CommonName: signer.Cert.Subject.CommonName, CA: true})
	next := t.existing[t.name(kubeletSignerNext)]
	pending := t.signer(next)
	if current || pending != nil && next.Type != corev1.SecretTypeTLS || rot.promoting {
		pending = nil
	}
	t.next = pending
	requests := t.existing[t.name("cakey-"+requestCA)]
	stored := readRequestCA(requests)
	if err := r.requestCA(t, requests, stored); err != nil {
		return err
	}
	t.wakeAt(certs.RenewalTime(t.requests.Cert))
	var err error
	switch {
	// The staged client CA brings a signer of its own.
	case rot.staged != nil && !rot.promoting || rot.stage:
		t.signerLost, t.promotion = signer == nil, rot.promotion
	// A fresh tenant: no component runs before the bundle exists, so its first signer needs no stages.
	case bundle == nil && signer == nil && pending == nil:
		if signer, err = r.newSigner(t); err != nil {
			return err
		}
	case !current:
		if err := r.stage(t, signer, pending, bundle); err != nil {
			return err
		}
	}
	// Once, since the write of the new signer records what was certified.
	if held := t.signer(t.existing[signerName]); rot.promoting && !rot.request().revoke && (held == nil || !held.Cert.Equal(signer.Cert)) {
		if rot.certified, err = r.certify(t, bundle); err != nil {
			return err
		}
	}
	kept, past := t.clientBundle(bundle, signer, pending, stored)
	t.record(kept, signer)
	// The signer before the bundle that trusts it.
	// In a promotion of the client CA the staged Secrets are deleted in between
	// (docs/decisions/staged-credential-rotation.md).
	if signer != nil && !t.promote {
		if err := r.applyRecording(ctx, t, signerName, signer, t.replacedSigners, request{}); err != nil {
			return err
		}
		t.renew(signer.Cert, t.cas[clientCA].Cert)
	}
	if rot.promoting {
		r.promote(ctx, t)
	}
	return r.writeClientBundle(ctx, t, bundle, kept, past)
}

func (r *Part) writeClientBundle(ctx context.Context, t *tenant, stored *corev1.Secret, kept, past []*x509.Certificate) error {
	pem, err := certs.Bundle(kept...)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, t.secret(lodiav1alpha1.ClientCASecret), corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: pem}, nil, t.restartTime(stored, t.reduces(stored, kept, past)), false)
	return nil
}

// restartTime is the annotation of one of timed: the stored time, or a new one where that is none or a component has to restart for the write.
// It goes with the content: with two writes, an operator that stops in between would lose the restart.
func (t *tenant) restartTime(stored *corev1.Secret, restarts bool) map[string]string {
	value := t.newTime.UTC().Format(time.RFC3339)
	if stored != nil && !restarts && !contract.RestartTime(stored.Annotations).IsZero() {
		value = stored.Annotations[lodiav1alpha1.RestartTimeAnnotation]
	}
	return map[string]string{lodiav1alpha1.RestartTimeAnnotation: value}
}

// restartOnChange is restartTime for a Secret whose every change restarts a component, and nil for one that is not among timed.
// A key that is not Lodia's is no change: where it stays, each run would restart the component again.
func (t *tenant) restartOnChange(name string, content map[string][]byte) map[string]string {
	if !slices.ContainsFunc(timed, func(s lodiav1alpha1.Secret) bool { return t.secret(s) == name }) {
		return nil
	}
	stored, changes := t.existing[name], false
	for key, value := range content {
		changes = changes || !bytes.Equal(data(stored, key), value)
	}
	return t.restartTime(stored, changes)
}

// reduces says whether the client CA bundle loses a certificate that still counts once the run writes kept
// (docs/decisions/trust-ends-with-a-restart.md).
// A root counts, expired or not.
// Any other certificate counts until it expires, since the controller manager ends all that a signer signs at the signer's own end
// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/certificates/authority/policies.go#L99-L101).
// A request CA past its day does not.
func (t *tenant) reduces(stored *corev1.Secret, kept, past []*x509.Certificate) bool {
	previous, _ := certs.ParseCerts(data(stored, lodiav1alpha1.CACertKey))
	return slices.ContainsFunc(previous, func(c *x509.Certificate) bool {
		return (bytes.Equal(c.RawIssuer, c.RawSubject) || !t.now.After(c.NotAfter)) && !slices.ContainsFunc(kept, c.Equal) && !slices.ContainsFunc(past, c.Equal)
	})
}

// record notes what the bundle keeps and no Secret of its own holds after the run, for the case that the bundle is lost (replacedKey).
func (t *tenant) record(bundle []*x509.Certificate, signer *certs.Certificate) {
	held := []*certs.Certificate{t.next, t.requests}
	if !t.promote {
		held = append(held, signer)
	}
	// The first is the client CA.
	for _, c := range bundle[1:] {
		switch _, isRequestCA := requestCAStamp(c); {
		case slices.ContainsFunc(held, func(h *certs.Certificate) bool { return h != nil && h.Cert.Equal(c) }):
		case isRequestCA:
			t.replacedRequestCAs = append(t.replacedRequestCAs, c)
		case t.isSigner(c):
			t.replacedSigners = append(t.replacedSigners, c)
		}
	}
	t.replacedSigners = newestKeys(t.replacedSigners, signerPredecessors)
	t.replacedRequestCAs = t.replacedRequestCAs[:min(len(t.replacedRequestCAs), requestCAPredecessors)]
}

// stage takes a signer that is due or lost through the three steps of docs/decisions/staged-credential-rotation.md.
func (r *Part) stage(t *tenant, signer, pending *certs.Certificate, bundle *corev1.Secret) error {
	previous, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
	var err error
	switch {
	case pending == nil:
		t.next, err = r.newSigner(t)
	case slices.ContainsFunc(previous, pending.Cert.Equal):
		// One second more, since the API server keeps that time to the second.
		t.promotion = t.appliedAt(bundle).Add(time.Second + r.SignerPropagation)
		t.promote = !t.now.Before(t.promotion)
		t.wakeAt(t.promotion)
	}
	t.signerLost = signer == nil && !t.promote
	return err
}

func (r *Part) newSigner(t *tenant) (*certs.Certificate, error) {
	return t.cas[clientCA].Issue(certs.Profile{CommonName: t.stamp("kubelet-signer"), CA: true}, t.now, r.LeafLifetime)
}

func (t *tenant) signer(s *corev1.Secret) *certs.Certificate {
	c, err := certs.Parse(data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey))
	if err != nil || !t.signs(t.cas[clientCA].Cert, c.Cert) {
		return nil
	}
	return c
}

// isSigner also takes a signer of the replaced client CA, while that is on the record: the two leave in one write, and the API server restarts once.
func (t *tenant) isSigner(c *x509.Certificate) bool {
	return t.signs(t.cas[clientCA].Cert, c) || slices.ContainsFunc(t.clientRotation.replaced, func(old *x509.Certificate) bool { return t.signs(old, c) })
}

func (t *tenant) signs(ca, c *x509.Certificate) bool {
	return c.IsCA && c.MaxPathLenZero && certs.Verify(c, ca, t.now) == nil
}

// appliedAt is when PKI last changed s, to the second, and zero once somebody has cleared the managed fields.
// What waits for that time then goes on at once: PKI does not write again what is right already, so the entry would never come back.
func (t *tenant) appliedAt(s *corev1.Secret) time.Time {
	for _, f := range s.ManagedFields {
		if f.Manager == contract.BuilderFieldManager && f.Operation == metav1.ManagedFieldsOperationApply && f.Time != nil {
			return f.Time.Time
		}
	}
	return time.Time{}
}

// kubeletSigner makes the writes that stage has left for the end of the run.
func (r *Part) kubeletSigner(ctx context.Context, t *tenant) error {
	if t.promote {
		if err := r.applyRecording(ctx, t, t.secret(lodiav1alpha1.KubeletSignerSecret), t.next, t.replacedSigners, request{}); err != nil {
			return err
		}
		// Only now its staged copy may go. A restart in between leaves that for the next run to delete.
		t.next = nil
	}
	name := t.name(kubeletSignerNext)
	s := t.existing[name]
	if t.next == nil {
		r.remove(ctx, t, s)
		return nil
	}
	if kept := t.signer(s); kept != nil && kept.Cert.Equal(t.next.Cert) {
		// The bytes that it stores, so that the apply changes metadata alone, which an immutable Secret admits.
		r.applySecret(ctx, t, name, corev1.SecretTypeTLS, map[string][]byte{lodiav1alpha1.TLSCertKey: s.Data[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: s.Data[lodiav1alpha1.TLSPrivateKeyKey]}, nil, nil, false)
		return nil
	}
	if s != nil && !overwritable(s) && r.remove(ctx, t, s) {
		delete(t.existing, name)
	}
	return r.applyTLS(ctx, t, name, t.next, false)
}

// A Secret's type never changes, nor does the data of an immutable one.
func overwritable(s *corev1.Secret) bool {
	return s.Type == corev1.SecretTypeTLS && !isImmutable(s)
}

func (r *Part) tls(ctx context.Context, t *tenant, name string, ca *certs.Certificate, p certs.Profile, lifetime time.Duration) error {
	s := t.existing[name]
	c, err := t.leaf(data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey), ca, p, lifetime)
	if err != nil {
		return err
	}
	return r.applyTLS(ctx, t, name, c, false)
}

func (r *Part) applyTLS(ctx context.Context, t *tenant, name string, c *certs.Certificate, immutable bool) error {
	content, err := tlsContent(c)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeTLS, content, nil, t.restartOnChange(name, content), immutable)
	return nil
}

func (r *Part) applyRecording(ctx context.Context, t *tenant, name string, c *certs.Certificate, replaced []*x509.Certificate, q request) error {
	content, err := tlsContent(c)
	if err != nil {
		return err
	}
	if len(replaced) > 0 {
		if content[replacedKey], err = certs.Bundle(replaced...); err != nil {
			return err
		}
	}
	q.into(content)
	r.applyExactly(ctx, t, name, content)
	return nil
}

// applyExactly takes every key out of a Secret that PKI does not write.
// An apply would keep one that another field manager holds, as after somebody has put a copy back
// (docs/decisions/rotations-run-from-secrets.md).
func (r *Part) applyExactly(ctx context.Context, t *tenant, name string, content map[string][]byte) {
	if s := t.existing[name]; s != nil && s.ResourceVersion != "" && t.writeErr == nil {
		dropped := map[string]any{}
		for key := range s.Data {
			if _, ok := content[key]; !ok {
				dropped[key] = nil
			}
		}
		if len(dropped) > 0 {
			// With the values that change, so that a departure's time lands in one write with the record that it ends.
			data := maps.Clone(dropped)
			for key, value := range content {
				if !bytes.Equal(s.Data[key], value) {
					data[key] = value
				}
			}
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": s.ResourceVersion}, "data": data})
			patched := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.Namespace}}
			if err == nil {
				err = consistency.Locked(r.Patch(ctx, patched, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(contract.BuilderFieldManager)))
			}
			if err != nil {
				t.writeErr = fmt.Errorf("remove %s from Secret %s: %w", strings.Join(slices.Sorted(maps.Keys(dropped)), ", "), name, err)
			} else {
				t.existing[name] = patched
				logReplaced(ctx, s, content)
			}
		}
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeTLS, content, nil, nil, false)
}

func tlsContent(c *certs.Certificate) (map[string][]byte, error) {
	cert, err := certs.CertPEM(c.Cert)
	if err != nil {
		return nil, err
	}
	key, err := certs.KeyPEM(c.Key)
	if err != nil {
		return nil, err
	}
	return map[string][]byte{lodiav1alpha1.TLSCertKey: cert, lodiav1alpha1.TLSPrivateKeyKey: key}, nil
}

func (r *Part) bundle(ctx context.Context, t *tenant, name string, bundle ...*x509.Certificate) error {
	pem, err := certs.Bundle(bundle...)
	if err != nil {
		return err
	}
	content := map[string][]byte{lodiav1alpha1.CACertKey: pem}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, content, nil, t.restartOnChange(name, content), false)
	return nil
}

// clientBundle is what the API server's client bundle holds after the run, and the replaced request CAs that signed nothing which is still valid.
func (t *tenant) clientBundle(old *corev1.Secret, signer, pending, stored *certs.Certificate) ([]*x509.Certificate, []*x509.Certificate) {
	bundle := []*x509.Certificate{t.cas[clientCA].Cert}
	rot := &t.clientRotation
	held := []*certs.Certificate{signer, pending, stored}
	if !rot.promoting {
		held = append(held, rot.staged, rot.stagedSigner)
	}
	for _, c := range held {
		if c != nil {
			bundle = append(bundle, c.Cert)
		}
	}
	bundle = append(bundle, rot.replaced...)
	successor := t.requests.Cert
	if stored != nil {
		successor = stored.Cert
	}
	previous, _ := certs.ParseCerts(data(old, lodiav1alpha1.CACertKey))
	previous = append(previous, rot.certified...)
	// A promotion left half done still signs with what <cp>-kubelet-signer holds.
	signerSecret := t.existing[t.secret(lodiav1alpha1.KubeletSignerSecret)]
	for _, pem := range [][]byte{data(signerSecret, lodiav1alpha1.TLSCertKey), data(signerSecret, replacedKey), data(t.existing[t.name("cakey-"+requestCA)], replacedKey)} {
		recorded, _ := certs.ParseCerts(pem)
		for _, c := range recorded {
			if !slices.ContainsFunc(previous, c.Equal) {
				previous = append(previous, c)
			}
		}
	}
	current, _ := requestCAStamp(successor)
	var replaced, predecessors []*x509.Certificate
	for _, c := range previous {
		stamp, isRequestCA := requestCAStamp(c)
		switch {
		case !c.IsCA || slices.ContainsFunc(bundle, c.Equal):
		case isRequestCA:
			if stamp < current && c.CheckSignatureFrom(c) == nil {
				predecessors = append(predecessors, c)
			}
		case t.isSigner(c):
			// Until it expires, as every certificate that it signed does then.
			replaced = append(replaced, c)
		}
	}
	slices.SortFunc(replaced, func(a, b *x509.Certificate) int {
		return cmp.Or(b.NotBefore.Compare(a.NotBefore), bytes.Compare(a.Raw, b.Raw))
	})
	kept := signerPredecessors
	// The one that the controller manager loaded is then among the replaced.
	if signer == nil {
		kept++
	}
	bundle = append(bundle, newestKeys(replaced, kept)...)
	slices.SortFunc(predecessors, func(a, b *x509.Certificate) int {
		stampA, _ := requestCAStamp(a)
		stampB, _ := requestCAStamp(b)
		return cmp.Compare(stampB, stampA)
	})
	limit := requestCAPredecessors
	// A lost request CA drops no kept one before its successor is stored.
	if stored == nil {
		limit++
	}
	// None of them counts as past then, so that the write which drops them has a new time, and the restart ends the streams that their certificates opened.
	if t.requestRotation.ends {
		return bundle, nil
	}
	var past []*x509.Certificate
	for i, c := range predecessors {
		// The longest request made before the successor has expired then, also by a clock that lags.
		end := successor.NotBefore.Add(certs.Backdate + certs.KubeconfigRequestLifetime + certs.Backdate)
		if !t.now.Before(end) {
			past = predecessors[i:]
			break
		}
		if i < limit {
			t.wakeAt(end)
			bundle = append(bundle, c)
		}
		successor = c
	}
	return bundle, past
}

// newestKeys keeps the certificates of the first n keys in list, which has to be newest first.
func newestKeys(list []*x509.Certificate, n int) []*x509.Certificate {
	var keys [][]byte
	return slices.DeleteFunc(list, func(c *x509.Certificate) bool {
		if slices.ContainsFunc(keys, func(k []byte) bool { return bytes.Equal(k, c.RawSubjectPublicKeyInfo) }) {
			return false
		}
		if len(keys) == n {
			return true
		}
		keys = append(keys, c.RawSubjectPublicKeyInfo)
		return false
	})
}

func (t *tenant) servingProfile() certs.Profile {
	cp := t.cp
	domain := string(cp.Spec.Networking.ClusterDomain)
	if domain == "" {
		domain = "cluster.local"
	}
	api := lodiav1alpha1.APIServerServiceName(t.cp.Name)
	p := certs.Profile{CommonName: "kube-apiserver", Usages: serverAuth}
	for _, name := range []string{"kubernetes", "kubernetes.default", "kubernetes.default.svc", "kubernetes.default.svc." + domain} {
		p.SAN(name)
	}
	for _, cidr := range cp.Spec.Networking.ServiceCIDRs {
		if prefix, err := netip.ParsePrefix(string(cidr)); err == nil {
			p.SAN(prefix.Masked().Addr().Next().String())
		}
	}
	for _, name := range []string{api, api + "." + cp.Namespace, api + "." + cp.Namespace + ".svc", "localhost", "127.0.0.1", t.apiServerHost, cp.Status.Endpoint.InCluster.Host} {
		p.SAN(name)
	}
	if api := cp.Spec.APIServer; api != nil {
		for _, san := range api.CertSANs {
			p.SAN(string(san))
		}
	}
	return p
}

func (t *tenant) konnectivityProfile() certs.Profile {
	p := certs.Profile{CommonName: "konnectivity-server", Usages: serverAuth}
	for _, name := range []string{"localhost", "127.0.0.1", t.konnectivityHost} {
		p.SAN(name)
	}
	return p
}

func (t *tenant) tunnelServingProfile() certs.Profile {
	p := certs.Profile{CommonName: "tunnel", Usages: serverAuth}
	p.SAN(t.tunnelHost)
	return p
}

type kubeconfig struct {
	secret lodiav1alpha1.Secret
	user   string
	// embed is for a kubeconfig that no pod mounts. The others name files beside them, which client-go reloads.
	embed bool
}

var kubeconfigs = []kubeconfig{
	{lodiav1alpha1.KonnectivityKubeconfigSecret, "system:konnectivity-server", false},
	{lodiav1alpha1.ControllerManagerKubeconfigSecret, "system:kube-controller-manager", false},
	{lodiav1alpha1.SchedulerKubeconfigSecret, "system:kube-scheduler", false},
	{lodiav1alpha1.LodiaKubeconfigSecret, contract.OperatorUser, true},
}

func (r *Part) kubeconfig(ctx context.Context, t *tenant, k kubeconfig) error {
	name := t.secret(k.secret)
	s := t.existing[name]
	certPEM, keyPEM := data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey)
	if k.embed {
		certPEM, keyPEM, _ = certs.Embedded(data(s, lodiav1alpha1.KubeconfigKey))
	}
	c, err := t.leaf(certPEM, keyPEM, t.cas[clientCA], certs.Profile{CommonName: k.user, Usages: clientAuth}, r.LeafLifetime)
	if err != nil {
		return err
	}
	cert, err := certs.CertPEM(c.Cert)
	if err != nil {
		return err
	}
	key, err := certs.KeyPEM(c.Key)
	if err != nil {
		return err
	}
	ca, err := certs.CertPEM(t.cas[clusterCA].Cert)
	if err != nil {
		return err
	}
	server := lodiav1alpha1.APIServerServiceURL(t.cp.Namespace, t.cp.Name)
	if !k.embed {
		// A pod of the namespace resolves the Service's bare name with one query and the URL's with three.
		// Each waits a second for a first nameserver that is dead, and the gate opens after three without an answer.
		server = "https://" + net.JoinHostPort(lodiav1alpha1.APIServerServiceName(t.cp.Name), strconv.Itoa(lodiav1alpha1.APIServerServicePort))
	}
	rendered, err := certs.Kubeconfig(t.cp.Name, server, k.user, ca, cert, key, k.embed)
	if err != nil {
		return err
	}
	content := map[string][]byte{lodiav1alpha1.KubeconfigKey: rendered}
	if !k.embed {
		content[lodiav1alpha1.CACertKey], content[lodiav1alpha1.TLSCertKey], content[lodiav1alpha1.TLSPrivateKeyKey] = ca, cert, key
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, content, nil, nil, false)
	return nil
}

// serviceAccountKey replaces no key that it cannot read, and makes none again that was lost
// (docs/decisions/lost-keys-are-put-back.md).
func (r *Part) serviceAccountKey(ctx context.Context, t *tenant) error {
	name := t.secret(lodiav1alpha1.ServiceAccountKeysSecret)
	if s := t.existing[name]; s != nil {
		if !isServiceAccountKey(s.Data[lodiav1alpha1.SigningKeyKey]) {
			t.unreadable = append(t.unreadable, name)
			return nil
		}
		r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, maps.Clone(s.Data), nil, nil, false)
		return nil
	}
	if t.controlledEtcdGeneration() > 0 {
		t.unreadable = append(t.unreadable, name)
		return nil
	}
	key, err := rsa.GenerateKey(rand.Reader, serviceAccountKeyBits)
	if err != nil {
		return err
	}
	pem, err := certs.KeyPEM(key)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.SigningKeyKey: pem}, nil, nil, false)
	return nil
}

func isServiceAccountKey(pem []byte) bool {
	key, err := certs.ParseKey(pem)
	rsaKey, ok := key.(*rsa.PrivateKey)
	return err == nil && ok && rsaKey.N.BitLen() >= serviceAccountKeyBits
}

// encryptionConfig replaces no configuration that it cannot read, and makes none again that was lost: what its keys encrypted would be lost, too
// (docs/decisions/lost-keys-are-put-back.md).
func (r *Part) encryptionConfig(ctx context.Context, t *tenant) error {
	name := t.secret(lodiav1alpha1.EncryptionConfigSecret)
	want := providerSecretbox
	if api := t.cp.Spec.APIServer; api != nil && api.Encryption != nil && api.Encryption.Provider != "" {
		want = api.Encryption.Provider
	}
	var providers []apiserverv1.ProviderConfiguration
	var labels map[string]string
	switch s := t.existing[name]; {
	case s != nil:
		existing, ok := readEncryptionConfig(s.Data[lodiav1alpha1.EncryptionConfigKey])
		if !ok {
			t.unreadable = append(t.unreadable, name)
			return nil
		}
		if uid, ok := s.Labels[backupUIDLabel]; ok {
			labels = map[string]string{backupUIDLabel: uid}
		}
		// Another provider comes only from an edit of the Secret by hand, since the schema keeps the one in spec.
		// What is there stays behind the new one, under its keys' names, which the API server wrote into every value that they encrypted
		// (kubernetes@v1.37.0 staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/config.go#L645-L661, #L695-L711).
		if providers = existing.Resources[0].Providers; providerOf(providers[0]) == want {
			r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.EncryptionConfigKey: s.Data[lodiav1alpha1.EncryptionConfigKey]}, labels, nil, false)
			return nil
		}
	case t.controlledEtcdGeneration() > 0:
		t.unreadable = append(t.unreadable, name)
		return nil
	case t.cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}):
		providers, labels = t.backupProviders, map[string]string{backupUIDLabel: string(t.backupUID)}
		if want == providerIdentity {
			providers = slices.DeleteFunc(providers, func(p apiserverv1.ProviderConfiguration) bool { return p.Identity != nil })
		}
	}
	first, err := newProvider(want, t.now)
	if err != nil {
		return err
	}
	cfg := apiserverv1.EncryptionConfiguration{
		TypeMeta:  metav1.TypeMeta{APIVersion: apiserverv1.SchemeGroupVersion.String(), Kind: "EncryptionConfiguration"},
		Resources: []apiserverv1.ResourceConfiguration{{Resources: []string{"secrets"}, Providers: append([]apiserverv1.ProviderConfiguration{first}, providers...)}},
	}
	rendered, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.EncryptionConfigKey: rendered}, labels, nil, false)
	return nil
}

// backupKeys reads the keys that a restore puts into its first encryption configuration
// (docs/decisions/backups-are-sealed.md).
func (r *Part) backupKeys(ctx context.Context, t *tenant) error {
	from := t.cp.Spec.RestoreFrom
	if from == (lodiav1alpha1.RestoreFrom{}) {
		return nil
	}
	name := from.BackupRef.Name
	restored, backup := t.cp.Status.Restore, t.backup
	// Never replaced once it is there: a lost status.restore is rebuilt while the API server runs.
	if s := t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)]; s != nil {
		uid, ok := s.Labels[backupUIDLabel]
		if !ok {
			return nil
		}
		if restored != (lodiav1alpha1.RestoreStatus{}) {
			if uid != string(restored.BackupRef.UID) {
				t.waitingForBackup = fmt.Sprintf("Secret %s holds the keys of Backup %s (UID %s), and the restored data needs those of UID %s; create the ControlPlane again from another Backup",
					s.Name, name, uid, restored.BackupRef.UID)
			}
			return nil
		}
		if backup.UID != "" && string(backup.UID) != uid {
			t.waitingForBackup = fmt.Sprintf("Secret %s holds the keys of Backup %s (UID %s), and a Backup created since has the name (UID %s): Lodia waits until the restore of the first is done, or the second is gone; DatastoreReady says how the restore goes",
				s.Name, name, uid, backup.UID)
		}
		return nil
	}
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	switch {
	case restored != (lodiav1alpha1.RestoreStatus{}) && backup.UID == "":
		t.waitingForBackup = fmt.Sprintf("Backup %s (UID %s), which was restored, is gone, and the keys of the restored data with it; create the ControlPlane again from another Backup", name, restored.BackupRef.UID)
		return nil
	case restored != (lodiav1alpha1.RestoreStatus{}) && backup.UID != restored.BackupRef.UID:
		t.waitingForBackup = fmt.Sprintf("Backup %s is a new one (UID %s), and the restored data needs the keys of UID %s; create the ControlPlane again from another Backup", name, backup.UID, restored.BackupRef.UID)
		return nil
	case backup.UID == "":
		t.waitingForBackup = "no Backup " + name
		return nil
	case restore.Failed(backup, ready):
		t.restoreFailed = restore.Unusable(backup, ready)
		return nil
	case ready == nil:
		t.waitingForBackup = "Backup " + name + " has no Ready yet"
		return nil
	case ready.Status != metav1.ConditionTrue || ready.Reason != lodiav1alpha1.ReasonCompleted:
		t.waitingForBackup = fmt.Sprintf("Backup %s is %s: %s", name, ready.Reason, ready.Message)
		return nil
	}
	keys := lodiav1alpha1.BackupEncryptionConfigSecretName(name)
	s := &corev1.Secret{}
	// Taken also while they are being deleted: the backup reconciler holds them until each restore that needs them has its own (RestoreSourceFinalizer).
	if err := client.IgnoreNotFound(r.Reader.Get(ctx, client.ObjectKey{Namespace: t.cp.Namespace, Name: keys}, s)); err != nil {
		return fmt.Errorf("read Secret %s: %w", keys, err)
	}
	if !metav1.IsControlledBy(s, backup) || !isImmutable(s) {
		t.waitingForBackup = fmt.Sprintf("Secret %s, the keys of Backup %s, does not exist or is not that Backup's; create the ControlPlane again from another Backup", keys, name)
		return nil
	}
	cfg, ok := readEncryptionConfig(s.Data[lodiav1alpha1.EncryptionConfigKey])
	if !ok {
		t.restoreFailed = fmt.Sprintf("Secret %s, the keys of Backup %s, cannot be read, and nothing writes them again; create the ControlPlane again from another Backup", keys, name)
		return nil
	}
	t.backupProviders, t.backupUID = cfg.Resources[0].Providers, backup.UID
	return nil
}

// encryptionScheme and encryptionCodecs are kube-apiserver's own
// (k8s.io/apiserver@v0.37.3 pkg/server/options/encryptionconfig/config.go#L141-L145).
var encryptionScheme, encryptionCodecs = func() (*runtime.Scheme, serializer.CodecFactory) {
	scheme := runtime.NewScheme()
	utilruntime.Must(apiserver.AddToScheme(scheme))
	utilruntime.Must(apiserverv1.AddToScheme(scheme))
	return scheme, serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// readEncryptionConfig takes a configuration of PKI's shape that kube-apiserver loads, which Lodia runs with reload on
// (k8s.io/apiserver@v0.37.3 pkg/server/options/encryptionconfig/config.go#L519-L535).
// KMS v1 is out: its gate has been off by default since 1.29 (config.go#L743-L747, pkg/features/kube_features.go#L404-L408).
func readEncryptionConfig(content []byte) (*apiserverv1.EncryptionConfiguration, bool) {
	decoded, err := runtime.Decode(encryptionCodecs.UniversalDecoder(), content)
	internal, ok := decoded.(*apiserver.EncryptionConfiguration)
	if err != nil || !ok || len(internal.Resources) != 1 || !slices.Equal(internal.Resources[0].Resources, []string{"secrets"}) ||
		len(validation.ValidateEncryptionConfiguration(internal, true)) > 0 ||
		slices.ContainsFunc(internal.Resources[0].Providers, func(p apiserver.ProviderConfiguration) bool { return p.KMS != nil && p.KMS.APIVersion == "v1" }) {
		return nil, false
	}
	cfg := &apiserverv1.EncryptionConfiguration{}
	return cfg, encryptionScheme.Convert(internal, cfg, nil) == nil
}

func providerOf(p apiserverv1.ProviderConfiguration) lodiav1alpha1.EncryptionProvider {
	switch {
	case p.Secretbox != nil:
		return providerSecretbox
	case p.AESCBC != nil:
		return providerAESCBC
	case p.Identity != nil:
		return providerIdentity
	default:
		return ""
	}
}

func newProvider(provider lodiav1alpha1.EncryptionProvider, now time.Time) (apiserverv1.ProviderConfiguration, error) {
	if provider == providerIdentity {
		return apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}}, nil
	}
	secret := make([]byte, encryptionKeyBytes)
	if _, err := rand.Read(secret); err != nil {
		return apiserverv1.ProviderConfiguration{}, err
	}
	// No two keys of a tenant share a name, not even when a provider comes back.
	// The API server reads a value with every key of its provider and name.
	// AES-CBC tells a wrong key by its padding alone, which passes about once in 256 reads
	// (kubernetes@v1.37.0 staging/src/k8s.io/apiserver/pkg/storage/value/transformer.go#L102-L169, encrypt/aes/aes.go#L224-L254).
	keys := []apiserverv1.Key{{Name: "key-" + strconv.FormatInt(now.UnixNano(), 10), Secret: base64.StdEncoding.EncodeToString(secret)}}
	switch provider {
	case providerSecretbox:
		return apiserverv1.ProviderConfiguration{Secretbox: &apiserverv1.SecretboxConfiguration{Keys: keys}}, nil
	case providerAESCBC:
		return apiserverv1.ProviderConfiguration{AESCBC: &apiserverv1.AESConfiguration{Keys: keys}}, nil
	default:
		return apiserverv1.ProviderConfiguration{}, fmt.Errorf("encryption provider %q is not supported", provider)
	}
}

// etcd also keeps the newest complete generation below the current one, expired or not, since the Etcd may still run on it.
// One of another CA is neither kept nor adopted.
func (r *Part) etcd(ctx context.Context, t *tenant) error {
	ca := t.cas[etcdCA]
	profiles := t.etcdProfiles()
	generations := slices.Sorted(maps.Keys(t.generations))
	current := 0
	if len(generations) > 0 {
		current = generations[len(generations)-1]
	}
	if kept := t.etcdGeneration(current, ca, profiles); kept != nil {
		for _, c := range kept {
			t.renew(c.Cert, ca.Cert)
		}
	} else {
		// Above every one present, so that it takes no name of a leftover.
		current++
		if err := r.issueEtcd(ctx, t, current, ca, profiles); err != nil {
			return err
		}
	}
	previous := 0
	for _, g := range generations {
		if g < current && t.etcdComplete(g) && t.chains(g, ca, profiles) {
			previous = g
		}
	}
	for _, g := range []int{current, previous} {
		r.adopt(ctx, t, g)
	}
	for _, g := range generations {
		if g == current || g == previous {
			continue
		}
		for _, role := range contract.EtcdCertificateRoles() {
			r.remove(ctx, t, t.existing[t.etcdName(role, g)])
		}
	}
	return nil
}

// remove says whether s is gone: only then may the run forget it. After a failed write it deletes nothing.
func (r *Part) remove(ctx context.Context, t *tenant, s *corev1.Secret) bool {
	if s == nil || s.DeletionTimestamp != nil || t.writeErr != nil {
		return false
	}
	err := consistency.Locked(r.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace}},
		client.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion}))
	if client.IgnoreNotFound(err) != nil {
		t.writeErr = fmt.Errorf("delete Secret %s: %w", s.Name, err)
		return false
	}
	return true
}

// adopt gives a kept generation its label and its owner back.
// Without the owner it would outlive the ControlPlane with its keys, and without the label the operator's cache would not show it.
func (r *Part) adopt(ctx context.Context, t *tenant, g int) {
	for _, role := range contract.EtcdCertificateRoles() {
		if s := t.existing[t.etcdName(role, g)]; s != nil && s.DeletionTimestamp == nil {
			r.applySecret(ctx, t, s.Name, s.Type, s.Data, nil, nil, true)
		}
	}
}

// issueEtcd writes a generation whole and immutable: etcd-druid restarts no member for new content under an old name.
func (r *Part) issueEtcd(ctx context.Context, t *tenant, g int, ca *certs.Certificate, profiles []etcdProfile) error {
	caPEM, err := certs.CertPEM(ca.Cert)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, t.etcdName(contract.EtcdCARole, g), corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: caPEM}, nil, nil, true)
	var expires time.Time
	for _, p := range profiles {
		c, err := ca.Issue(p.profile, t.now, r.LeafLifetime)
		if err != nil {
			return err
		}
		t.renew(c.Cert, ca.Cert)
		if err := r.applyTLS(ctx, t, t.etcdName(p.role, g), c, true); err != nil {
			return err
		}
		expires = c.Cert.NotAfter
	}
	if t.writeErr == nil {
		logf.FromContext(ctx).Info("wrote a new generation of etcd's certificates", "generation", g, "expires", expires.UTC().Format(time.RFC3339))
	}
	return nil
}

func (t *tenant) etcdComplete(g int) bool {
	for _, role := range contract.EtcdCertificateRoles() {
		if s := t.existing[t.etcdName(role, g)]; s == nil || s.DeletionTimestamp != nil {
			return false
		}
	}
	return true
}

func (t *tenant) etcdGeneration(g int, ca *certs.Certificate, profiles []etcdProfile) map[contract.EtcdCertificateRole]*certs.Certificate {
	if g == 0 || !t.etcdComplete(g) {
		return nil
	}
	if s := t.existing[t.etcdName(contract.EtcdCARole, g)]; !isImmutable(s) || !holdsOnly(s, ca) {
		return nil
	}
	kept := make(map[contract.EtcdCertificateRole]*certs.Certificate, len(profiles))
	for _, p := range profiles {
		s := t.existing[t.etcdName(p.role, g)]
		c, err := certs.Parse(s.Data[lodiav1alpha1.TLSCertKey], s.Data[lodiav1alpha1.TLSPrivateKeyKey])
		if !isImmutable(s) || err != nil || !t.current(c, ca, p.profile) {
			return nil
		}
		kept[p.role] = c
	}
	return kept
}

// chains asks for no validity, since the Etcd may still run on an expired generation.
func (t *tenant) chains(g int, ca *certs.Certificate, profiles []etcdProfile) bool {
	if !holdsOnly(t.existing[t.etcdName(contract.EtcdCARole, g)], ca) {
		return false
	}
	for _, p := range profiles {
		s := t.existing[t.etcdName(p.role, g)]
		c, err := certs.Parse(s.Data[lodiav1alpha1.TLSCertKey], s.Data[lodiav1alpha1.TLSPrivateKeyKey])
		if err != nil || c.Cert.CheckSignatureFrom(ca.Cert) != nil {
			return false
		}
	}
	return true
}

func holdsOnly(s *corev1.Secret, ca *certs.Certificate) bool {
	bundle, err := certs.ParseCerts(s.Data[lodiav1alpha1.CACertKey])
	return err == nil && len(bundle) == 1 && bundle[0].Equal(ca.Cert)
}

func (t *tenant) etcdName(role contract.EtcdCertificateRole, generation int) string {
	return contract.EtcdCertificateSecretName(t.cp.Name, role, generation)
}

func (t *tenant) secret(s lodiav1alpha1.Secret) string {
	return s.Name(t.cp.Name)
}

type etcdProfile struct {
	role    contract.EtcdCertificateRole
	profile certs.Profile
}

// etcdProfiles are the certificates that etcd-druid expects (docs/decisions/etcd-druid-assumptions.md).
func (t *tenant) etcdProfiles() []etcdProfile {
	n := contract.EtcdName(t.cp.Name)
	forms := func(names ...string) []string {
		var out []string
		for _, s := range names {
			out = append(out, s, s+"."+t.cp.Namespace, s+"."+t.cp.Namespace+".svc", s+"."+t.cp.Namespace+".svc.cluster.local")
		}
		return out
	}
	local := []string{n + "-local"}
	loopback := []net.IP{net.ParseIP("127.0.0.1")}
	return []etcdProfile{
		{contract.EtcdServerRole, certs.Profile{CommonName: n, Usages: serverClientAuth, DNSNames: slices.Concat(local, forms(n+"-client", "*."+n+"-peer"), []string{"localhost"}), IPAddresses: loopback}},
		{contract.EtcdPeerRole, certs.Profile{CommonName: n + "-peer", Usages: serverClientAuth, DNSNames: forms(n+"-peer", "*."+n+"-peer")}},
		{contract.EtcdBackupRestoreRole, certs.Profile{CommonName: n + "-backup-restore", Usages: serverAuth, DNSNames: slices.Concat(local, forms(n+"-client", "*."+n+"-peer"), []string{"localhost"}), IPAddresses: loopback}},
		{contract.EtcdClientRole, certs.Profile{CommonName: n + "-client", Usages: clientAuth}},
	}
}

func (r *Part) applySecret(ctx context.Context, t *tenant, name string, typ corev1.SecretType, content map[string][]byte, labels, annotations map[string]string, immutable bool) {
	cp := t.cp
	labels = maps.Clone(labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[lodiav1alpha1.ControlPlaneLabel] = cp.Name
	s := t.existing[name]
	changes := s == nil || s.Type != typ || !maps.EqualFunc(s.Data, content, bytes.Equal)
	if !changes && t.owns(s) && holds(s.Labels, labels) && holds(s.Annotations, annotations) && (!immutable || isImmutable(s)) {
		return
	}
	if t.writeErr == nil {
		if t.writeErr = r.write(ctx, t, name, typ, content, labels, annotations, immutable); t.writeErr == nil && changes && s != nil {
			logReplaced(ctx, s, content)
		}
	}
	// An etcd generation, which alone is immutable, counts only under its label and its owner.
	if t.writeErr != nil && (changes || immutable) {
		t.pending = append(t.pending, name)
	}
}

// logReplaced leaves a line where another certificate or key takes the place of the one that s held for itself.
// A bundle of CAs, the address in a kubeconfig and what a rotation records are none.
func logReplaced(ctx context.Context, s *corev1.Secret, content map[string][]byte) {
	own := ownCertificates(content)
	if _, bundle := content[lodiav1alpha1.CACertKey]; bundle && len(own) == 0 || len(own) > 0 && slices.EqualFunc(own, ownCertificates(s.Data), (*x509.Certificate).Equal) {
		return
	}
	log := logf.FromContext(ctx).WithValues("secret", client.ObjectKeyFromObject(s))
	if len(own) > 0 {
		log = log.WithValues("expires", own[0].NotAfter.UTC().Format(time.RFC3339))
	}
	log.Info("wrote a certificate or a key")
}

func (r *Part) write(ctx context.Context, t *tenant, name string, typ corev1.SecretType, content map[string][]byte, labels, annotations map[string]string, immutable bool) error {
	cp := t.cp
	owner := metav1ac.OwnerReference().
		WithAPIVersion(lodiav1alpha1.GroupVersion.String()).
		WithKind(kind).
		WithName(cp.Name).
		WithUID(cp.UID).
		WithController(true).
		WithBlockOwnerDeletion(true)
	secret := corev1ac.Secret(name, cp.Namespace).WithLabels(labels).WithAnnotations(annotations).WithOwnerReferences(owner).WithType(typ).WithData(content)
	if immutable {
		secret.WithImmutable(true)
	}
	applied, err := consistency.Content(secret)
	if err != nil {
		return err
	}
	if err := r.Apply(ctx, client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner(contract.BuilderFieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("apply Secret %s: %w", name, err)
	}
	t.existing[name] = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace, Labels: labels, Annotations: annotations,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: *owner.APIVersion, Kind: kind, Name: cp.Name, UID: cp.UID, Controller: owner.Controller}},
			// As the API server keeps it, for appliedAt.
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: contract.BuilderFieldManager, Operation: metav1.ManagedFieldsOperationApply, Time: &metav1.Time{Time: t.now.Truncate(time.Second)}}}},
		Type:      typ,
		Data:      content,
		Immutable: secret.Immutable,
	}
	return nil
}

func (t *tenant) owns(s *corev1.Secret) bool {
	return slices.ContainsFunc(s.OwnerReferences, func(o metav1.OwnerReference) bool {
		return o.UID == t.cp.UID && o.Controller != nil && *o.Controller
	})
}

func holds(stored, want map[string]string) bool {
	for k, v := range want {
		if stored[k] != v {
			return false
		}
	}
	return true
}
