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
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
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

// kubeletSignerNext is <cp>-kubelet-signer-next, the kubelet signer PKI has
// staged and no component mounts.
const kubeletSignerNext = "kubelet-signer-next"

// replacedKey holds, in <cp>-kubelet-signer and the request CA's Secret, the
// certificates of the signers or request CAs they replaced that the client CA
// bundle keeps, from which a lost bundle is written again as it was.
const replacedKey = "replaced.crt"

type caBundle struct {
	ca     string
	bundle lodiav1alpha1.Secret
}

// caBundles are the CAs of a ControlPlane. A CA's bundle proves the tenant had
// that CA, and so does an etcd generation of its own, so a CA is created only
// when neither the bundle, its key Secret nor such a generation exists.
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

// written are the Secrets PKI writes for every ControlPlane, the etcd
// certificate generations and the tunnel's aside.
var written = []lodiav1alpha1.Secret{
	lodiav1alpha1.CABundleSecret, lodiav1alpha1.ClientCASecret, lodiav1alpha1.FrontProxyCASecret, lodiav1alpha1.EtcdCASecret,
	lodiav1alpha1.KubeletSignerSecret, lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.APIServerKubeletClientSecret, lodiav1alpha1.APIServerEtcdClientSecret,
	lodiav1alpha1.FrontProxyClientSecret, lodiav1alpha1.KonnectivityServerSecret, lodiav1alpha1.KonnectivityKubeconfigSecret,
	lodiav1alpha1.ControllerManagerKubeconfigSecret, lodiav1alpha1.SchedulerKubeconfigSecret, lodiav1alpha1.LodiaKubeconfigSecret, lodiav1alpha1.AdminKubeconfigSecret,
	lodiav1alpha1.ServiceAccountKeysSecret, lodiav1alpha1.EncryptionConfigSecret,
}

// names are PKI's Secrets of a ControlPlane, <cp>-<name>, beside the etcd
// generations <cp>-etcd-<role>-<g>. They are reserved: PKI finds them by name,
// labelled or not. The tunnel's are reserved in gateway mode only, so that a
// foreign Secret under a name a ControlPlane can never use, as the endpoint's
// mode is immutable, stops none of its issuance.
func names(cp *lodiav1alpha1.ControlPlane) []string {
	names := []string{"cakey-cluster", "cakey-client", clientCANext, "cakey-front-proxy", "cakey-etcd", "cakey-kubeconfig-requests", kubeletSignerNext}
	for _, s := range written {
		names = append(names, string(s))
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		names = append(names, "cakey-"+tunnelCA, string(lodiav1alpha1.TunnelCASecret), string(lodiav1alpha1.TunnelServingSecret), string(lodiav1alpha1.TunnelClientSecret))
	}
	return names
}

const (
	// serviceAccountKeyBits is RSA 2048: OIDC makes RS256 mandatory for every
	// provider, so it is what a federation partner accepts.
	serviceAccountKeyBits = 2048
	encryptionKeyBytes    = 32

	providerIdentity  lodiav1alpha1.EncryptionProvider = "identity"
	providerSecretbox lodiav1alpha1.EncryptionProvider = "secretbox"
	providerAESCBC    lodiav1alpha1.EncryptionProvider = "aescbc"

	// backupUIDLabel records on a restore's encryption configuration the UID
	// of the Backup whose keys it holds, which status.restore must name.
	backupUIDLabel = "lodia.io/backup-uid"

	// requestCAPredecessors is how many replaced request CAs the client CA
	// bundle keeps at most beside a stored one.
	requestCAPredecessors = 10
	// signerPredecessors is how many keys of replaced kubelet signers the
	// client CA bundle keeps at most beside a usable one: an old signer and
	// its certificate under the client CA that replaced its own count once.
	signerPredecessors = 10
)

var (
	serverAuth       = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	clientAuth       = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	serverClientAuth = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
)

type tenant struct {
	cp *lodiav1alpha1.ControlPlane
	// existing holds PKI's Secrets that this ControlPlane or nobody controls,
	// for a restore only this ControlPlane's; foreign, those another owner
	// keeps; unadopted, those a restore finds without its controller.
	existing    map[string]*corev1.Secret
	foreign     []foreign
	unadopted   []string
	generations map[int]bool
	now         time.Time
	// wake is the earliest renewal, CA notice or CA expiry still ahead.
	wake time.Time
	// cas sign; caCerts holds every CA on the server, expired ones included.
	cas        map[string]*certs.Certificate
	caCerts    map[string]*x509.Certificate
	missingCAs []string
	expiredCAs []string
	unreadable []string
	// bareCAs are the CAs whose key Secret and bundle are both gone beside
	// etcd generation bareGeneration of this ControlPlane, in caBundles'
	// order.
	bareCAs        []caBundle
	bareGeneration int
	// backupProviders are the providers a restore without an encryption
	// configuration copies, from the Backup of backupUID; waitingForBackup
	// says why there are none yet, or why the configuration is not the
	// restore's, and restoreFailed why the Backup never gives them.
	backupProviders  []apiserverv1.ProviderConfiguration
	backupUID        types.UID
	waitingForBackup string
	restoreFailed    string
	// gated is a restore that issues nothing until it has its Backup's keys.
	gated            bool
	endpoint         *endpoint
	konnectivityHost string
	// tunnelHost is status.endpoint.tunnel's, in gateway mode only.
	tunnelHost string
	// requests is the request CA the pass writes at its end.
	requests *certs.Certificate
	// next is what <cp>-kubelet-signer-next holds after the pass, which
	// promote moves into <cp>-kubelet-signer; without one the pass deletes
	// that Secret. signerLost reports a staged signer replacing one that
	// cannot sign, written at promotion if the pass knows that time.
	next       *certs.Certificate
	promote    bool
	signerLost bool
	promotion  time.Time
	// replacedSigners and replacedRequestCAs are what the client CA bundle of
	// the pass keeps of the signers and request CAs that no Secret of theirs
	// holds after it, which <cp>-kubelet-signer and the request CA's Secret
	// record.
	replacedSigners, replacedRequestCAs []*x509.Certificate
	// signerWithoutBundle is the newest etcd generation of this ControlPlane
	// that the pass found while neither a usable kubelet signer nor a client
	// CA bundle that holds a certificate exists, 0 for none.
	signerWithoutBundle int
	// clientRotation and requestRotation are the client CA's rotation and the
	// request CA's, bundleFound whether <cp>-client-ca held a certificate when
	// the pass read it, and check what the check of the tenant's ConfigMap
	// waits for, or how it was refused.
	clientRotation, requestRotation rotation
	bundleFound                     bool
	check                           string
	// writeErr is the pass's first failed write, joined with the failed late
	// writes'. No write follows it but the other late writes, and pending
	// names what the pass had to change but did not write.
	writeErr error
	pending  []string
}

type foreign struct {
	name  string
	owner metav1.OwnerReference
}

type endpoint struct {
	host string
	port int32
}

func (e *endpoint) url() string {
	return "https://" + net.JoinHostPort(e.host, strconv.Itoa(int(e.port)))
}

func newTenant(cp *lodiav1alpha1.ControlPlane, now time.Time) *tenant {
	t := &tenant{cp: cp, existing: map[string]*corev1.Secret{}, generations: map[int]bool{}, now: now, cas: map[string]*certs.Certificate{}, caCerts: map[string]*x509.Certificate{}}
	if e := cp.Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
		t.endpoint = &endpoint{host: e.APIServer.Host, port: e.APIServer.Port}
		t.konnectivityHost = e.Konnectivity.Host
		if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && e.Tunnel != (lodiav1alpha1.HostPort{}) {
			t.tunnelHost = e.Tunnel.Host
		}
	}
	return t
}

func (t *tenant) name(suffix string) string {
	return t.cp.Name + "-" + suffix
}

// reserved reports whether name is one of PKI's, and the etcd generation it
// belongs to, if any.
func (t *tenant) reserved(name string) (int, bool) {
	suffix, ok := strings.CutPrefix(name, t.cp.Name+"-")
	if !ok {
		return 0, false
	}
	if slices.Contains(names(t.cp), suffix) {
		return 0, true
	}
	_, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name)
	return g, ok
}

// read takes the Secrets under PKI's names, labelled or not: the labelled ones
// whole, and the namespace's metadata to find the others, so that no list
// carries the data of every Secret in the namespace.
func (r *Reconciler) read(ctx context.Context, t *tenant) error {
	ns := t.cp.Namespace
	var labelled corev1.SecretList
	if err := r.Reader.List(ctx, &labelled, client.InNamespace(ns), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: t.cp.Name}); err != nil {
		return err
	}
	all := &metav1.PartialObjectMetadataList{}
	all.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("SecretList"))
	if err := r.Reader.List(ctx, all, client.InNamespace(ns)); err != nil {
		return err
	}
	whole := make(map[string]*corev1.Secret, len(labelled.Items))
	for i := range labelled.Items {
		whole[labelled.Items[i].Name] = &labelled.Items[i]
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
				return err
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
	return nil
}

// held records a Secret another owner keeps, and one a restore does not
// control: a restore adopts nothing
// (docs/decisions/restore-replaces-the-source.md).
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

// renew schedules c's renewal, unless c already ends with its CA: a new
// certificate would not outlive it.
func (t *tenant) renew(c, ca *x509.Certificate) {
	if c.NotAfter.Before(ca.NotAfter) {
		t.wakeAt(certs.RenewalTime(c))
	}
}

// requeueAfter rounds up, so that no pass a deadline schedules starts before
// it.
func (t *tenant) requeueAfter() time.Duration {
	after := bindingsPeriod
	if !t.wake.IsZero() {
		after = min(after, t.wake.Sub(t.now))
	}
	return max((after + time.Second - 1).Truncate(time.Second), time.Second)
}

// foreignRequeue waits for the garbage collector when every foreign Secret
// is a previous ControlPlane's of this name, and for a person otherwise.
func (t *tenant) foreignRequeue() time.Duration {
	if len(t.foreign) == 0 {
		return time.Minute
	}
	for _, f := range t.foreign {
		if !ownership.IsControlPlane(f.owner) || f.owner.Name != t.cp.Name {
			return time.Minute
		}
	}
	return 10 * time.Second
}

func (t *tenant) credentials() *lodiav1alpha1.CredentialsStatus {
	ref := func(secret lodiav1alpha1.Secret) lodiav1alpha1.LocalReference {
		if name := t.secret(secret); t.existing[name] != nil {
			return lodiav1alpha1.LocalReference{Name: name}
		}
		return lodiav1alpha1.LocalReference{}
	}
	return credentialRefs(&lodiav1alpha1.CredentialsStatus{AdminKubeconfigSecretRef: ref(lodiav1alpha1.AdminKubeconfigSecret), CABundleSecretRef: ref(lodiav1alpha1.CABundleSecret), NotAfter: t.notAfter()})
}

// notAfter is the earliest NotAfter among the certificates PKI's Secrets hold
// after the pass's writes: each Secret's own, not a CA bundle's, which keeps
// a replaced kubelet signer until it expires and a replaced request CA until
// 24 h 5 min after its successor's issuance, or until the end of a rotation
// of the request CA drops it sooner (clientBundle), and of the etcd
// generations the newest complete one alone, since no member runs the
// previous one once the roll ends. The staged kubelet signer and client CA
// are mounted nowhere.
func (t *tenant) notAfter() *metav1.Time {
	newest := 0
	for name := range t.existing {
		if _, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name); ok && g > newest && t.etcdComplete(g) {
			newest = g
		}
	}
	var earliest *metav1.Time
	for name, s := range t.existing {
		if _, g, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name); ok && g != newest || name == t.name(kubeletSignerNext) || name == t.name(clientCANext) {
			continue
		}
		pem := data(s, lodiav1alpha1.TLSCertKey)
		if kubeconfig := data(s, lodiav1alpha1.KubeconfigKey); pem == nil && kubeconfig != nil {
			pem, _, _ = certs.Embedded(kubeconfig)
		}
		parsed, err := certs.ParseCerts(pem)
		if err != nil {
			continue
		}
		for _, c := range parsed {
			if earliest == nil || c.NotAfter.Before(earliest.Time) {
				earliest = &metav1.Time{Time: c.NotAfter}
			}
		}
	}
	return earliest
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

// issue writes the kubelet signer's staged writes, the request CA and the etcd
// generations last, so that none of the three blocks another, and a
// generation's five creates come after the single creates of the others. A
// restore writes nothing until it has its Backup's keys, so that its CAs and
// keys are born in the pass that writes its first etcd generation.
func (r *Reconciler) issue(ctx context.Context, t *tenant) error {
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
		if err := r.tls(ctx, t, t.secret(lodiav1alpha1.APIServerKubeletClientSecret), cluster, certs.Profile{CommonName: "kube-apiserver-kubelet-client", Organizations: []string{"lodia:kubelet-api-admins"}, Usages: clientAuth}, r.LeafLifetime); err != nil {
			return err
		}
		if t.endpoint != nil {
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
		for _, k := range t.kubeconfigs() {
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
		if err := r.tls(ctx, t, t.secret(lodiav1alpha1.TunnelClientSecret), tunnel, certs.Profile{CommonName: "lodia-tunnel-client", Usages: clientAuth}, certs.TunnelClientLifetime); err != nil {
			return err
		}
	}

	if err := r.serviceAccountKey(ctx, t); err != nil {
		return err
	}
	if err := r.encryptionConfig(ctx, t); err != nil {
		return err
	}
	late := []func(context.Context, *tenant) error{r.stagedCA}
	if t.requests != nil {
		late = append(late, r.kubeletSigner, func(ctx context.Context, t *tenant) error {
			return r.applyRecording(ctx, t, t.name("cakey-"+requestCA), t.requests, t.replacedRequestCAs, t.requestRotation.held)
		})
	}
	if etcd != nil {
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

// ca creates a CA only for a tenant with neither its key Secret, nor its
// bundle, nor an etcd generation of its own: each CA is created in the
// tenant's first pass, which writes its first generation last, and a new CA
// in place of a lost or expired one would cut off what trusts it, every
// client or node at once, or the API server from the etcd members.
func (r *Reconciler) ca(ctx context.Context, t *tenant, name string, bundle lodiav1alpha1.Secret) error {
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
		if err := r.applyTLS(ctx, t, secret, c, nil, false); err != nil {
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

// controlledEtcdGeneration is the newest etcd generation that a Secret this
// ControlPlane controls names in its label, 0 for none. A Secret being deleted
// counts: etcd-druid's finalizer holds those the Etcd names.
func (t *tenant) controlledEtcdGeneration() int {
	newest := 0
	for _, s := range t.existing {
		if g, err := strconv.Atoi(s.Labels[lodiav1alpha1.EtcdCertificatesLabel]); err == nil && g > newest && metav1.IsControlledBy(s, t.cp) {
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

// readRequestCA is readCA for the request CA, which also carries the stamp
// of the pass that issued it.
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

// requestCAStamp is the stamp in a request CA's subject, false for any other
// certificate.
func requestCAStamp(c *x509.Certificate) (int64, bool) {
	stamp, ok := strings.CutPrefix(c.Subject.CommonName, requestCA+"-ca@")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(stamp, 10, 64)
	return n, err == nil
}

func (r *Reconciler) notice(t *tenant, ca *x509.Certificate) {
	t.wakeAt(ca.NotAfter.Add(-r.CAExpiryNotice))
	t.wakeAt(ca.NotAfter)
}

// clientCAs keeps the client CA bundle, the kubelet signer and the request CA.
// The bundle adds a signer or a request CA only once its key is stored. A
// tenant with neither the bundle, a usable signer nor a pending signer is a
// fresh one: its first signer is written before the bundle that trusts it,
// since no component runs before the bundle exists; every later one is
// staged. Beside an etcd generation of the tenant's own, neither a bundle
// that holds a certificate nor a usable signer is a lost signer whose
// certificate no Secret holds, while the running pods still sign with it and
// trust it, so neither the bundle, the signer nor the request CA is written.
// A new request CA is written at the end of the pass, and the next pass,
// which that write starts, adds it, as the kubeconfig request reconciler
// signs only with one the bundle holds. A request CA that cannot be read is
// replaced at once: the bundle keeps the old one for every certificate it
// signed. A rotation of the request CA writes a new one as well, and once its
// time has come the bundle keeps none issued before it (requestCA).
// <cp>-kubelet-signer and the request CA's Secret record what the bundle
// keeps of those they replaced, so that a lost bundle is written again as it
// was.
func (r *Reconciler) clientCAs(ctx context.Context, t *tenant) error {
	signerName := t.secret(lodiav1alpha1.KubeletSignerSecret)
	signer := t.signer(t.existing[signerName])
	rot := &t.clientRotation
	if rot.promoting {
		signer = rot.stagedSigner
	}
	bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]
	if trusted, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey)); len(trusted) == 0 && signer == nil {
		if t.signerWithoutBundle = t.controlledEtcdGeneration(); t.signerWithoutBundle > 0 {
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
	case rot.staged != nil && !rot.promoting || rot.stage:
		t.signerLost, t.promotion = signer == nil, rot.promotion
	case bundle == nil && signer == nil && pending == nil:
		if signer, err = r.newSigner(t); err != nil {
			return err
		}
	case !current:
		if err := r.stage(t, signer, pending, bundle); err != nil {
			return err
		}
	}
	if held := t.signer(t.existing[signerName]); rot.promoting && !rot.request().revoke && (held == nil || !held.Cert.Equal(signer.Cert)) {
		if rot.certified, err = r.certify(t, bundle); err != nil {
			return err
		}
	}
	kept, past := t.clientBundle(bundle, signer, pending, stored)
	t.record(kept, signer)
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

// writeClientBundle writes kept as <cp>-client-ca over stored, stamped by
// reduction, with the stored published time.
func (r *Reconciler) writeClientBundle(ctx context.Context, t *tenant, stored *corev1.Secret, kept, past []*x509.Certificate) error {
	pem, err := certs.Bundle(kept...)
	if err != nil {
		return err
	}
	annotations := map[string]string{lodiav1alpha1.ClientTrustReductionTimeAnnotation: t.reduction(stored, kept, past)}
	if stored != nil && stored.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation] != "" {
		annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation] = stored.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation]
	}
	r.applySecret(ctx, t, t.secret(lodiav1alpha1.ClientCASecret), corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: pem}, nil, annotations, false)
	return nil
}

// reduction is the time the client CA bundle carries once the pass writes
// kept: where kept drops from the stored bundle a self-issued certificate,
// expired or not, or any other certificate not yet expired, but a request CA
// past its day, which clientBundle returns among the past ones outside the
// end of a rotation of the request CA, or where no stored bundle carries a
// time, since nothing would tell whether it dropped one, the pass's own or a
// second past the later of the stored one and the stored published time when
// that is later, since the API server's template never takes an earlier time
// and a published time later than the stamp owes no check; the stored one
// otherwise.
// kube-apiserver takes every certificate of client-ca-file for an anchor
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/dynamic_cafile_content.go#L269-L281,
// https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/client-go/util/cert/io.go#L88-L98),
// at which Go's verification ends a chain once the anchor's key verifies the
// child's signature and the anchor is valid, checking neither that it is
// self-issued nor its own signature
// (https://github.com/golang/go/blob/go1.27.4/src/crypto/x509/verify.go#L742-L791),
// and it verifies a client certificate per request, so a watch or an exec
// it authenticated under an anchor runs on until the API server restarts
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go#L147-L203,
// https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/apiserver/config.go#L198-L200).
// An expired certificate that is not self-issued moves nothing: a replaced
// kubelet signer, which a renewal drops only once it has expired, leaves
// after every certificate it signed has expired, since the controller
// manager ends each at the signer's own end
// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/certificates/authority/policies.go#L99-L101).
func (t *tenant) reduction(stored *corev1.Secret, kept, past []*x509.Certificate) string {
	now := t.now.UTC()
	if stored == nil {
		return now.Format(time.RFC3339)
	}
	value := stored.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation]
	at, err := time.Parse(time.RFC3339, value)
	previous, _ := certs.ParseCerts(data(stored, lodiav1alpha1.CACertKey))
	if err == nil && !slices.ContainsFunc(previous, func(c *x509.Certificate) bool {
		return (bytes.Equal(c.RawIssuer, c.RawSubject) || !t.now.After(c.NotAfter)) && !slices.ContainsFunc(kept, c.Equal) && !slices.ContainsFunc(past, c.Equal)
	}) {
		return value
	}
	if published, err := time.Parse(time.RFC3339, stored.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation]); err == nil && published.After(at) {
		at = published
	}
	if next := at.Add(time.Second).UTC(); next.After(now) {
		now = next
	}
	return now.Format(time.RFC3339)
}

// record takes from the bundle the pass writes the signers and request CAs
// that <cp>-kubelet-signer, <cp>-kubelet-signer-next and the request CA's
// Secret no longer hold after the pass, at most as many of each as the bundle
// keeps once their successors are stored.
func (t *tenant) record(bundle []*x509.Certificate, signer *certs.Certificate) {
	held := []*certs.Certificate{t.next, t.requests}
	if !t.promote {
		held = append(held, signer)
	}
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

// stage replaces a signer that is due or cannot sign in three passes, since
// the controller manager signs with <cp>-kubelet-signer as soon as its file
// changes, while each API server trusts a signer only once the kubelet has
// updated its <cp>-client-ca. A new signer is written to
// <cp>-kubelet-signer-next at the end of the pass; the next pass adds it to
// the bundle; a pass that finds it in the bundle, unchanged by PKI for
// SignerPropagation, promotes it. A stored pending signer is never issued
// again.
func (r *Reconciler) stage(t *tenant, signer, pending *certs.Certificate, bundle *corev1.Secret) error {
	previous, _ := certs.ParseCerts(data(bundle, lodiav1alpha1.CACertKey))
	var err error
	switch {
	case pending == nil:
		t.next, err = r.newSigner(t)
	case !slices.ContainsFunc(previous, pending.Cert.Equal):
		t.wakeAt(t.now.Add(r.SignerPropagation))
	default:
		// The entry's time is kept to the second, so the change it records
		// may have come up to a second later.
		t.promotion = appliedAt(bundle).Add(time.Second + r.SignerPropagation)
		t.promote = !t.now.Before(t.promotion)
		t.wakeAt(t.promotion)
	}
	t.signerLost = signer == nil && !t.promote
	return err
}

func (r *Reconciler) newSigner(t *tenant) (*certs.Certificate, error) {
	return t.cas[clientCA].Issue(certs.Profile{CommonName: t.stamp("kubelet-signer"), CA: true}, t.now, r.LeafLifetime)
}

// signer reads a kubelet signer, matched by no subject: an intermediate the
// client CA signed, valid now, that signs no further CA.
func (t *tenant) signer(s *corev1.Secret) *certs.Certificate {
	c, err := certs.Parse(data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey))
	if err != nil || !t.signs(t.cas[clientCA].Cert, c.Cert) {
		return nil
	}
	return c
}

// isSigner says whether the bundle and the signer's record keep c as a
// kubelet signer: one the client CA signed, or, while the CA a promotion
// replaced is on the record, one that CA signed, which then leaves with it.
func (t *tenant) isSigner(c *x509.Certificate) bool {
	return t.signs(t.cas[clientCA].Cert, c) || slices.ContainsFunc(t.clientRotation.replaced, func(old *x509.Certificate) bool { return t.signs(old, c) })
}

func (t *tenant) signs(ca, c *x509.Certificate) bool {
	return c.IsCA && c.MaxPathLenZero && certs.Verify(c, ca, t.now) == nil
}

// appliedAt is when PKI last changed s, the time the API server keeps in PKI's
// entry of its managed fields, and zero once somebody has cleared them. What
// waits for that time then goes on at once: PKI does not write again what is
// already right, so the entry would never come back.
func appliedAt(s *corev1.Secret) time.Time {
	for _, f := range s.ManagedFields {
		if f.Manager == fieldManager && f.Operation == metav1.ManagedFieldsOperationApply && f.Time != nil {
			return f.Time.Time
		}
	}
	return time.Time{}
}

// kubeletSigner writes what stage left for the end of the pass: a promotion
// writes <cp>-kubelet-signer and then deletes <cp>-kubelet-signer-next, which a
// restart in between leaves equal to it for the next pass to delete. A
// <cp>-kubelet-signer-next that an apply cannot overwrite is deleted before
// a new signer is staged in it; one that holds the pending signer keeps the
// bytes it stores, in whatever encoding, so the apply changes only its
// metadata, which an immutable Secret admits.
func (r *Reconciler) kubeletSigner(ctx context.Context, t *tenant) error {
	if t.promote {
		if err := r.applyRecording(ctx, t, t.secret(lodiav1alpha1.KubeletSignerSecret), t.next, t.replacedSigners, request{}); err != nil {
			return err
		}
		t.next = nil
	}
	name := t.name(kubeletSignerNext)
	s := t.existing[name]
	if t.next == nil {
		r.remove(ctx, t, s)
		return nil
	}
	if kept := t.signer(s); kept != nil && kept.Cert.Equal(t.next.Cert) {
		r.applySecret(ctx, t, name, corev1.SecretTypeTLS, map[string][]byte{lodiav1alpha1.TLSCertKey: s.Data[lodiav1alpha1.TLSCertKey], lodiav1alpha1.TLSPrivateKeyKey: s.Data[lodiav1alpha1.TLSPrivateKeyKey]}, nil, nil, false)
		return nil
	}
	if s != nil && !overwritable(s) && r.remove(ctx, t, s) {
		delete(t.existing, name)
	}
	return r.applyTLS(ctx, t, name, t.next, nil, false)
}

// overwritable reports whether an apply can put a new signer into s: a
// Secret's type and an immutable Secret's data never change.
func overwritable(s *corev1.Secret) bool {
	return s.Type == corev1.SecretTypeTLS && !isImmutable(s)
}

func (r *Reconciler) tls(ctx context.Context, t *tenant, name string, ca *certs.Certificate, p certs.Profile, lifetime time.Duration) error {
	s := t.existing[name]
	c, err := t.leaf(data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey), ca, p, lifetime)
	if err != nil {
		return err
	}
	return r.applyTLS(ctx, t, name, c, nil, false)
}

func (r *Reconciler) applyTLS(ctx context.Context, t *tenant, name string, c *certs.Certificate, labels map[string]string, immutable bool) error {
	content, err := tlsContent(c)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeTLS, content, labels, nil, immutable)
	return nil
}

// applyRecording writes a signer or a request CA with the certificates of the
// ones it replaced, under replacedKey, and with q, the request of a rotation
// of the request CA, and nothing else.
func (r *Reconciler) applyRecording(ctx context.Context, t *tenant, name string, c *certs.Certificate, replaced []*x509.Certificate, q request) error {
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

// applyExactly writes a Secret that carries a record, which holds exactly the
// data PKI writes: an apply leaves a key that another field manager holds too,
// and the runbook puts a Secret back with kubectl apply --server-side, which
// holds every key of the copy, so a key PKI no longer writes is first removed
// by a patch under the resourceVersion the pass read. The patch also carries
// every value the pass changes, so that they land in one write with the
// removal, a departure's time with the record it ends; the apply then takes
// them over with the data hash, which on these Secrets only PKI's next apply
// reads.
func (r *Reconciler) applyExactly(ctx context.Context, t *tenant, name string, content map[string][]byte) {
	if s := t.existing[name]; s != nil && s.ResourceVersion != "" && t.writeErr == nil {
		dropped := map[string]any{}
		for key := range s.Data {
			if _, ok := content[key]; !ok {
				dropped[key] = nil
			}
		}
		if len(dropped) > 0 {
			data := maps.Clone(dropped)
			for key, value := range content {
				if !bytes.Equal(s.Data[key], value) {
					data[key] = value
				}
			}
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": s.ResourceVersion}, "data": data})
			patched := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.Namespace}}
			if err == nil {
				err = r.Patch(ctx, patched, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(fieldManager))
			}
			if err != nil {
				t.writeErr = fmt.Errorf("remove %s from Secret %s: %w", strings.Join(slices.Sorted(maps.Keys(dropped)), ", "), name, err)
			} else {
				t.existing[name] = patched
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

func (r *Reconciler) bundle(ctx context.Context, t *tenant, name string, bundle ...*x509.Certificate) error {
	pem, err := certs.Bundle(bundle...)
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: pem}, nil, nil, false)
	return nil
}

// clientBundle holds the client CA, the signers and the request CAs. It keeps
// every replaced signer isSigner takes until it expires, as the controller
// manager ends each certificate a signer signs with it, those of the newest
// signerPredecessors keys at most; without a usable signer, the one the
// controller manager loaded is among them, and one more key is kept. A
// replaced request CA, a root of its own known by its subject, is kept until
// the longest request created before its successor was issued has expired,
// plus the backdate for a verifier's clock that lags; at most the newest
// requestCAPredecessors.
// Without a stored request CA, the newest one's successor is the one the pass
// writes, and one more is kept, so that a lost request CA drops no kept one
// before its successor is stored. The replaced ones come from the old bundle,
// the signer <cp>-kubelet-signer holds, which a promotion left half done
// still signs with, and the records of <cp>-kubelet-signer and the request
// CA's Secret, under the same rules. It also returns the replaced request CAs past that
// time, whatever the limit. Once the time of a rotation of the request CA has
// come it keeps no request CA issued before the stored one and returns none
// of them among the past ones, past their time or not, so that the write that
// drops them is stamped and the API server's roll ends the streams their
// certificates opened.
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
			replaced = append(replaced, c)
		}
	}
	slices.SortFunc(replaced, func(a, b *x509.Certificate) int {
		return cmp.Or(b.NotBefore.Compare(a.NotBefore), bytes.Compare(a.Raw, b.Raw))
	})
	kept := signerPredecessors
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
	if stored == nil {
		limit++
	}
	if t.requestRotation.ends {
		return bundle, nil
	}
	var past []*x509.Certificate
	for i, c := range predecessors {
		if issued := successor.NotBefore.Add(certs.Backdate); !t.now.Before(issued.Add(certs.KubeconfigRequestLifetime + certs.Backdate)) {
			past = predecessors[i:]
			break
		}
		if i < limit {
			bundle = append(bundle, c)
		}
		successor = c
	}
	return bundle, past
}

// newestKeys keeps of list, newest first, the certificates of its first n
// keys.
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
	for _, name := range []string{api, api + "." + cp.Namespace, api + "." + cp.Namespace + ".svc", "localhost", "127.0.0.1", t.endpoint.host, cp.Status.Endpoint.InCluster.Host} {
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
	p := certs.Profile{CommonName: "lodia-tunnel", Usages: serverAuth}
	p.SAN(t.tunnelHost)
	return p
}

// kubeconfigs are the kubeconfigs PKI writes under the client CA.
func (t *tenant) kubeconfigs() []kubeconfig {
	internal := lodiav1alpha1.APIServerServiceURL(t.cp.Namespace, t.cp.Name)
	kubeconfigs := []kubeconfig{
		{lodiav1alpha1.KonnectivityKubeconfigSecret, "system:konnectivity-server", nil, internal, false},
		{lodiav1alpha1.ControllerManagerKubeconfigSecret, "system:kube-controller-manager", nil, internal, false},
		{lodiav1alpha1.SchedulerKubeconfigSecret, "system:kube-scheduler", nil, internal, false},
		{lodiav1alpha1.LodiaKubeconfigSecret, "lodia:operator", nil, internal, true},
	}
	if t.endpoint != nil {
		kubeconfigs = append(kubeconfigs, kubeconfig{lodiav1alpha1.AdminKubeconfigSecret, "kubernetes-admin", []string{clusterAdmins}, t.endpoint.url(), true})
	}
	return kubeconfigs
}

type kubeconfig struct {
	secret lodiav1alpha1.Secret
	user   string
	groups []string
	server string
	// embed puts the certificates inline, for a kubeconfig that leaves the
	// pod world; otherwise they are files beside it, which client-go reloads.
	embed bool
}

func (r *Reconciler) kubeconfig(ctx context.Context, t *tenant, k kubeconfig) error {
	name := t.secret(k.secret)
	s := t.existing[name]
	certPEM, keyPEM := data(s, lodiav1alpha1.TLSCertKey), data(s, lodiav1alpha1.TLSPrivateKeyKey)
	if k.embed {
		certPEM, keyPEM, _ = certs.Embedded(data(s, lodiav1alpha1.KubeconfigKey))
	}
	c, err := t.leaf(certPEM, keyPEM, t.cas[clientCA], certs.Profile{CommonName: k.user, Organizations: k.groups, Usages: clientAuth}, r.LeafLifetime)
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
	rendered, err := certs.Kubeconfig(t.cp.Name, k.server, k.user, ca, cert, key, k.embed)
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

// serviceAccountKey keeps <cp>-sa-keys, lodia-signer's file contract. A key
// it cannot read is never replaced, nor a lost one made again beside an etcd
// generation of the tenant's own: every token it signed would stop verifying.
func (r *Reconciler) serviceAccountKey(ctx context.Context, t *tenant) error {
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

// encryptionConfig puts the spec's provider first with a new key when the
// configuration's first provider is another, which only a hand edit of the
// Secret gives, since the schema keeps a ControlPlane's provider, and keeps
// the providers it found so that what they encrypted stays readable, their
// keys under the names the API server wrote into every value they encrypted
// (kubernetes@v1.37.0 staging/src/k8s.io/apiserver/pkg/server/options/encryptionconfig/config.go#L645-L661,
// #L695-L711). A configuration it cannot read is never replaced, nor a lost
// one made again beside an etcd generation of the tenant's own: the data its
// keys encrypted would be lost. A restore's first configuration puts the new
// key before the Backup's providers, and identity once.
func (r *Reconciler) encryptionConfig(ctx context.Context, t *tenant) error {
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

// backupKeys reads the providers a restore copies into its first encryption
// configuration, and only for that one, from the Backup of the UID
// status.restore names once it is set. It waits on a configuration whose
// record names another Backup than the one now of that name, or, once
// status.restore is set, than the one restored, and never replaces it: a
// lost status.restore is rebuilt while the API server runs. A Get that finds
// nothing leaves its object empty: an absent Backup has no UID, an absent
// Secret is not the Backup's. Keys being deleted are taken: the backup
// reconciler holds them until this restore has them, once the Backup's copy
// is marked as going only for a restore registered on it before the mark or
// completed. A Backup no restore
// waits for, and keys that cannot be read, which nothing writes again, fail
// the restore.
func (r *Reconciler) backupKeys(ctx context.Context, t *tenant) error {
	from := t.cp.Spec.RestoreFrom
	if from == (lodiav1alpha1.RestoreFrom{}) {
		return nil
	}
	name := from.BackupRef.Name
	key := client.ObjectKey{Namespace: t.cp.Namespace, Name: name}
	restored := t.cp.Status.Restore
	backup := &lodiav1alpha1.Backup{}
	if s := t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)]; s != nil {
		uid, ok := s.Labels[backupUIDLabel]
		if !ok {
			return nil
		}
		if restored != (lodiav1alpha1.RestoreStatus{}) {
			if uid != string(restored.BackupRef.UID) {
				t.waitingForBackup = fmt.Sprintf("%s holds the keys of Backup %s with UID %s, and the restore was of UID %s, whose keys the restored data needs; restore another Backup",
					s.Name, name, uid, restored.BackupRef.UID)
			}
			return nil
		}
		if err := client.IgnoreNotFound(r.Get(ctx, key, backup)); err != nil {
			return err
		}
		if backup.UID != "" && string(backup.UID) != uid {
			t.waitingForBackup = fmt.Sprintf("%s holds the keys of Backup %s with UID %s, and the Backup of that name now has UID %s; PKI checks the Backup's UID and not its keys, and waits while the Backup of that name exists, until status.restore names UID %s; DatastoreReady says how the restore goes",
				s.Name, name, uid, backup.UID, uid)
		}
		return nil
	}
	err := r.Get(ctx, key, backup)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	switch {
	case restored != (lodiav1alpha1.RestoreStatus{}) && backup.UID == "":
		t.waitingForBackup = fmt.Sprintf("Backup %s with UID %s, which the restore was of, is gone, and its keys with it; restore another Backup", name, restored.BackupRef.UID)
		return nil
	case restored != (lodiav1alpha1.RestoreStatus{}) && backup.UID != restored.BackupRef.UID:
		t.waitingForBackup = fmt.Sprintf("Backup %s has UID %s, and the restore was of UID %s, whose keys the restored data needs; restore another Backup", name, backup.UID, restored.BackupRef.UID)
		return nil
	case backup.UID == "":
		t.waitingForBackup = "no Backup " + name
		return nil
	case restore.Failed(backup, ready):
		t.restoreFailed = fmt.Sprintf("Backup %s is %s: %s; restore another Backup", name, ready.Reason, ready.Message)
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
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: t.cp.Namespace, Name: keys}, s)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	if !metav1.IsControlledBy(s, backup) || !isImmutable(s) {
		t.waitingForBackup = keys + " does not exist, or is not Backup " + name + "'s"
		return nil
	}
	cfg, ok := readEncryptionConfig(s.Data[lodiav1alpha1.EncryptionConfigKey])
	if !ok {
		t.restoreFailed = fmt.Sprintf("%s, the keys of Backup %s, cannot be read, and nothing writes them again; restore another Backup", keys, name)
		return nil
	}
	t.backupProviders, t.backupUID = cfg.Resources[0].Providers, backup.UID
	return nil
}

// encryptionScheme and encryptionCodecs are kube-apiserver's for its
// encryption configuration (k8s.io/apiserver@v0.37.3
// pkg/server/options/encryptionconfig/config.go#L141-L145).
var encryptionScheme, encryptionCodecs = func() (*runtime.Scheme, serializer.CodecFactory) {
	scheme := runtime.NewScheme()
	utilruntime.Must(apiserver.AddToScheme(scheme))
	utilruntime.Must(apiserverv1.AddToScheme(scheme))
	return scheme, serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// readEncryptionConfig accepts a configuration of PKI's shape, one resource
// entry, for secrets, that decodes and validates as kube-apiserver loads it,
// with reload on, as the API server Lodia runs reloads the file
// (k8s.io/apiserver@v0.37.3
// pkg/server/options/encryptionconfig/config.go#L519-L535), and that holds no
// KMS v1 provider, which kube-apiserver refuses unless its KMSv1 gate is on,
// off by default since 1.29 (config.go#L743-L747,
// pkg/features/kube_features.go#L404-L408).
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

// newProvider names its key after the nanosecond of the pass, so no two keys
// of a tenant share a name, not even when a provider comes back: the API
// server reads a value with every key whose provider and name prefix it, and
// AES-CBC tells a wrong key only by its padding, which passes about once in
// 256 reads (kubernetes@v1.37.0
// staging/src/k8s.io/apiserver/pkg/storage/value/transformer.go#L102-L169,
// encrypt/aes/aes.go#L224-L254).
func newProvider(provider lodiav1alpha1.EncryptionProvider, now time.Time) (apiserverv1.ProviderConfiguration, error) {
	if provider == providerIdentity {
		return apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}}, nil
	}
	secret := make([]byte, encryptionKeyBytes)
	if _, err := rand.Read(secret); err != nil {
		return apiserverv1.ProviderConfiguration{}, err
	}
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

// etcd keeps the current generation and the newest complete one below it
// that chains to the etcd CA, expired or not, which the Etcd may still run
// on, and deletes every other: a generation of another CA, a predecessor's or
// one written by hand, is neither kept nor adopted. A new generation is
// numbered above every one present, labelled or not, so it never takes a name
// a leftover holds.
func (r *Reconciler) etcd(ctx context.Context, t *tenant) error {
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

// remove deletes s as PKI read it, unless a write of the pass failed or s is
// being deleted, and reports whether it deleted s or found it gone: only then
// may the pass forget s.
func (r *Reconciler) remove(ctx context.Context, t *tenant, s *corev1.Secret) bool {
	if s == nil || s.DeletionTimestamp != nil || t.writeErr != nil {
		return false
	}
	err := r.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace}},
		client.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion})
	if client.IgnoreNotFound(err) != nil {
		t.writeErr = fmt.Errorf("delete Secret %s: %w", s.Name, err)
		return false
	}
	return true
}

// adopt applies a kept generation whole, its data unchanged, wherever it
// lacks this ControlPlane's labels or owner reference: an orphaned generation
// would outlive its ControlPlane with its keys, and one without its label is
// invisible to the label-filtered cache.
func (r *Reconciler) adopt(ctx context.Context, t *tenant, g int) {
	labels := map[string]string{lodiav1alpha1.EtcdCertificatesLabel: strconv.Itoa(g)}
	for _, role := range contract.EtcdCertificateRoles() {
		if s := t.existing[t.etcdName(role, g)]; s != nil && s.DeletionTimestamp == nil {
			r.applySecret(ctx, t, s.Name, s.Type, s.Data, labels, nil, true)
		}
	}
}

// issueEtcd writes generation g whole and immutable: etcd-druid rolls the
// members only for a new Secret name, never for one changed in place.
func (r *Reconciler) issueEtcd(ctx context.Context, t *tenant, g int, ca *certs.Certificate, profiles []etcdProfile) error {
	caPEM, err := certs.CertPEM(ca.Cert)
	if err != nil {
		return err
	}
	labels := map[string]string{lodiav1alpha1.EtcdCertificatesLabel: strconv.Itoa(g)}
	r.applySecret(ctx, t, t.etcdName(contract.EtcdCARole, g), corev1.SecretTypeOpaque, map[string][]byte{lodiav1alpha1.CACertKey: caPEM}, labels, nil, true)
	for _, p := range profiles {
		c, err := ca.Issue(p.profile, t.now, r.LeafLifetime)
		if err != nil {
			return err
		}
		t.renew(c.Cert, ca.Cert)
		if err := r.applyTLS(ctx, t, t.etcdName(p.role, g), c, labels, true); err != nil {
			return err
		}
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

// chains reports whether complete generation g's ca.crt holds ca alone and
// each of its leaves is signed by ca, whatever their validity.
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

// etcdProfiles are the certificates etcd-druid expects for the Etcd named
// <cp>-etcd.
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
		{contract.EtcdBackupRestoreRole, certs.Profile{CommonName: n + "-backup-restore", Usages: serverAuth, DNSNames: slices.Concat(local, forms(n+"-client"), []string{"localhost"}), IPAddresses: loopback}},
		{contract.EtcdClientRole, certs.Profile{CommonName: n + "-client", Usages: clientAuth}},
	}
}

// applySecret writes a Secret unless it already holds what PKI writes: its
// data, labels and annotations, the data hash among them. While writeErr
// holds a failed write it writes nothing, and records a Secret whose type or
// data had to change, or a generation whose labels or owner had to: the
// Datastore sees a generation by them.
func (r *Reconciler) applySecret(ctx context.Context, t *tenant, name string, typ corev1.SecretType, content map[string][]byte, labels, annotations map[string]string, immutable bool) {
	cp := t.cp
	labels = maps.Clone(labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[lodiav1alpha1.ControlPlaneLabel] = cp.Name
	annotations = maps.Clone(annotations)
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[lodiav1alpha1.DataHashAnnotation] = lodiav1alpha1.DataHash(content)
	s := t.existing[name]
	changes := s == nil || s.Type != typ || !maps.EqualFunc(s.Data, content, bytes.Equal)
	if !changes && t.owns(s) && holds(s.Labels, labels) && holds(s.Annotations, annotations) && (!immutable || isImmutable(s)) {
		return
	}
	if t.writeErr == nil {
		t.writeErr = r.write(ctx, t, name, typ, content, labels, annotations, immutable)
	}
	if t.writeErr != nil && (changes || labels[lodiav1alpha1.EtcdCertificatesLabel] != "") {
		t.pending = append(t.pending, name)
	}
}

func (r *Reconciler) write(ctx context.Context, t *tenant, name string, typ corev1.SecretType, content map[string][]byte, labels, annotations map[string]string, immutable bool) error {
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
	if err := r.Apply(ctx, secret, client.FieldOwner(fieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("apply Secret %s: %w", name, err)
	}
	t.existing[name] = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace, Labels: labels, Annotations: annotations,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: *owner.APIVersion, Kind: kind, Name: cp.Name, UID: cp.UID, Controller: owner.Controller}},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: fieldManager, Operation: metav1.ManagedFieldsOperationApply, Time: &metav1.Time{Time: t.now.Truncate(time.Second)}}}},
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
