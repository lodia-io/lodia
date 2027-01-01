// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
)

const (
	clusterDrain = 15*time.Minute + 2*time.Second
	month        = 30 * day
)

type clusterCAs struct {
	ca                      *x509.Certificate
	links, replaced, bundle []*x509.Certificate
	key                     *corev1.Secret
}

func readClusterCAs(t *testing.T, cp *lodiav1alpha1.ControlPlane) clusterCAs {
	t.Helper()
	s := clusterCAs{key: secretOf(t, cp, "dev-cakey-cluster")}
	s.ca = parseTLS(t, s.key).Cert
	s.links = certificatesIn(t, cp, "dev-cakey-cluster", "links.crt")
	s.replaced = certificatesIn(t, cp, "dev-cakey-cluster", "replaced.crt")
	s.bundle = certificatesIn(t, cp, "dev-ca-bundle", lodiav1alpha1.CACertKey)
	return s
}

func clusterTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *pki.Part, *clocktesting.FakePassiveClock) {
	t.Helper()
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlaneAt(t, namespace, gatewayEndpoint())
	publishGatewayEndpoint(t, cp)
	reconcile(t, r, cp)
	reportComponents(t, cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1"}})
	return cp, r, clock
}

func reportComponents(t *testing.T, cp *lodiav1alpha1.ControlPlane, components map[string]any) {
	t.Helper()
	for _, reported := range components {
		reported, _ := reported.(map[string]any)
		reported["desiredReplicas"], reported["readyReplicas"] = 1, 1
	}
	applyStatusAs(t, cp, "test/components", map[string]any{"components": components})
}

func bundleStamp(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	return secretOf(t, cp, "dev-ca-bundle").Annotations[lodiav1alpha1.RestartTimeAnnotation]
}

func reportClusterCATaken(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	applyStatusAs(t, cp, "test/tenant-cluster-ca", map[string]any{"addons": map[string]any{"clusterCATime": bundleStamp(t, cp)}})
}

func ofClusterCA(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential = lodiav1alpha1.RotationCredentialClusterCA
}

func withoutGrace(s *lodiav1alpha1.CredentialRotationSpec) {
	s.GracePeriodSeconds = nil
}

func handshake(ctx context.Context, server, client *tls.Config) error {
	listener, err := tls.Listen("tcp", "127.0.0.1:0", server)
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()
	go func() {
		if c, err := listener.Accept(); err == nil {
			_, _ = c.Write([]byte("."))
			_ = c.Close()
		}
	}()
	c, err := (&tls.Dialer{Config: client}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	_, err = c.Read(make([]byte, 1))
	return err
}

var clusterServers = map[string]string{"dev-apiserver-serving": apiHost, "dev-konnectivity-server": konnectivityHost, "dev-tunnel-serving": tunnelHost}

func refusedBy(t *testing.T, cp *lodiav1alpha1.ControlPlane, at time.Time, trusted ...*x509.Certificate) []string {
	t.Helper()
	pool := x509.NewCertPool()
	for _, c := range trusted {
		pool.AddCert(c)
	}
	secrets, now := secretsOf(t, cp), func() time.Time { return at }
	pair := func(name string) []tls.Certificate {
		t.Helper()
		held, err := tls.X509KeyPair(secrets[name].Data[lodiav1alpha1.TLSCertKey], secrets[name].Data[lodiav1alpha1.TLSPrivateKeyKey])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return []tls.Certificate{held}
	}
	var refused []string
	for name, host := range clusterServers {
		if secrets[name] != nil && handshake(t.Context(), &tls.Config{Certificates: pair(name), MinVersion: tls.VersionTLS12}, &tls.Config{RootCAs: pool, ServerName: host, Time: now, MinVersion: tls.VersionTLS12}) != nil {
			refused = append(refused, name)
		}
	}
	const kubelets = "dev-apiserver-kubelet-client"
	kubelet := &tls.Config{Certificates: pair("dev-front-proxy-client"), ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, Time: now, MinVersion: tls.VersionTLS12}
	if secrets[kubelets] != nil && handshake(t.Context(), kubelet, &tls.Config{Certificates: pair(kubelets), InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) != nil {
		refused = append(refused, kubelets)
	}
	slices.Sort(refused)
	return refused
}

func expectAccepted(t *testing.T, cp *lodiav1alpha1.ControlPlane, clock *clocktesting.FakePassiveClock, when string, trusted ...*x509.Certificate) {
	t.Helper()
	if refused := refusedBy(t, cp, clock.Now(), trusted...); len(refused) > 0 {
		t.Errorf("%s who trusts %v refuses %v", when, subjects(trusted), refused)
	}
}

func clusterLeavesOf(t *testing.T, cp *lodiav1alpha1.ControlPlane, ca *x509.Certificate) []string {
	t.Helper()
	var of []string
	for name, s := range secretsOf(t, cp) {
		if _, serves := clusterServers[name]; (serves || name == "dev-apiserver-kubelet-client") && parseTLS(t, s).Cert.CheckSignatureFrom(ca) == nil {
			of = append(of, name)
		}
	}
	slices.Sort(of)
	return of
}

var allClusterLeaves = []string{"dev-apiserver-kubelet-client", "dev-apiserver-serving", "dev-konnectivity-server", "dev-tunnel-serving"}

func expectClusterLeaves(t *testing.T, cp *lodiav1alpha1.ControlPlane, when string, ca *x509.Certificate, want ...string) {
	t.Helper()
	if of := clusterLeavesOf(t, cp, ca); !slices.Equal(of, want) {
		t.Errorf("%s %s has signed %v, want %v", when, ca.Subject.CommonName, of, want)
	}
}

func clusterBegun(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) clusterCAs {
	t.Helper()
	var before string
	if bundle := secretsOf(t, cp)["dev-ca-bundle"]; bundle != nil {
		before = string(bundle.Data[lodiav1alpha1.CACertKey])
	}
	pass(t, r, clock, cp)
	s := readClusterCAs(t, cp)
	if strings.Contains(before, string(mustPEM(t, s.ca))) || !slices.Equal(uidsOn(s.key), []types.UID{o.UID}) || !containsCert(s.bundle, s.ca) {
		t.Fatalf("dev-cakey-cluster holds %s for %v beside the bundle %v, want a new cluster CA in the bundle, for %s", s.ca.Subject.CommonName, uidsOn(s.key), subjects(s.bundle), o.UID)
	}
	return s
}

func clusterEnded(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) clusterCAs {
	t.Helper()
	clusterBegun(t, r, clock, cp, o)
	reportClusterCATaken(t, cp)
	clock.SetTime(time.Now().Add(clusterDrain))
	reconcileOnce(t, r, cp)
	s := readClusterCAs(t, cp)
	if len(s.replaced) != 0 || len(s.bundle) != 1 {
		t.Fatalf("dev-cakey-cluster still records %v, and the bundle holds %v", subjects(s.replaced), subjects(s.bundle))
	}
	reportClusterCATaken(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	return s
}

func servingStamp(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	return secretOf(t, cp, "dev-apiserver-serving").Annotations[lodiav1alpha1.RestartTimeAnnotation]
}

const tenantBehind = "; if that takes long, the conditions of ControlPlane dev say why"

func TestARotationOfTheClusterCARunsToCompleted(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-rotation")
	first, stamp := readClusterCAs(t, cp), servingStamp(t, cp)
	o := newRotation(t, cp, "rotate", 0, ofClusterCA, replacing)
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes}
	b := clusterBegun(t, r, clock, cp, o)
	order := []string{
		"apply dev-cakey-cluster", "apply dev-ca-bundle", "apply dev-apiserver-kubelet-client", "apply dev-apiserver-serving", "apply dev-konnectivity-server", "apply dev-tunnel-serving",
		"apply dev-konnectivity-kubeconfig", "apply dev-controller-manager-kubeconfig", "apply dev-scheduler-kubeconfig", "apply dev-lodia-kubeconfig",
	}
	if !slices.Equal(writes, order) {
		t.Errorf("the first run did %v, want %v", writes, order)
	}
	expectClusterLeaves(t, cp, "after the first run", b.ca, allClusterLeaves...)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	shown := time.Time{}
	for _, name := range allClusterLeaves {
		if at := appliedAt(t, secretOf(t, cp, name)); at.After(shown) {
			shown = at
		}
	}
	want := "the old cluster CA leaves dev-ca-bundle once every server of the control plane shows a certificate of the new one, at " + stampOf(shown.Add(15*time.Minute+time.Second)) + ", and the tenant has it"
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != want {
		t.Errorf("while the servers take the certificates the object says %q, want %q", message, want)
	}
	if end := freshRotation(t, o).Status.GraceEndTime; end != nil {
		t.Errorf("a rotation with a link has a grace that ends at %s", end)
	}
	clock.SetTime(shown.Add(15 * time.Minute))
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); len(s.replaced) != 1 {
		t.Errorf("the old cluster CA has left before every server shows a certificate of the new one: %v", subjects(s.bundle))
	}

	clock.SetTime(shown.Add(15*time.Minute + time.Second))
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); len(s.replaced) != 1 || len(s.bundle) != 2 {
		t.Errorf("the old cluster CA has left before the tenant has the new one: dev-cakey-cluster records %v beside the bundle %v", subjects(s.replaced), subjects(s.bundle))
	}
	if message, want := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting), "the old cluster CA leaves dev-ca-bundle once the tenant has the new one"+tenantBehind; message != want {
		t.Errorf("before the tenant has the new cluster CA the object says %q, want %q", message, want)
	}

	reportClusterCATaken(t, cp)
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); len(s.replaced) != 0 || len(s.bundle) != 1 || !s.bundle[0].Equal(b.ca) || len(s.links) != 1 {
		t.Fatalf("at the end the bundle holds %v beside %d links, want the new cluster CA alone and one link", subjects(s.bundle), len(s.links))
	}
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig"} {
		if held := certificatesIn(t, cp, name, lodiav1alpha1.CACertKey); len(held) != 1 || !held[0].Equal(b.ca) {
			t.Errorf("%s trusts %v at the end", name, subjects(held))
		}
	}
	if message, want := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting), "the old cluster CA has left dev-ca-bundle, and the rotation ends once the tenant has that"+tenantBehind; message != want {
		t.Errorf("before the tenant has the bundle the object says %q, want %q", message, want)
	}
	expectAccepted(t, cp, clock, "after the end", first.ca)
	if got := servingStamp(t, cp); got != stamp {
		t.Errorf("a rotation with a link moved the stamp of dev-apiserver-serving from %s to %s", stamp, got)
	}

	reportClusterCATaken(t, cp)
	clock.SetTime(clock.Now().Add(time.Minute))
	reconcileOnce(t, r, cp)
	want = "every node that joined before " + stampOf(clock.Now().Add(15*time.Minute)) +
		" and every kubeconfig from before it still trust the old cluster CA: if its key leaked, replace them; join commands and MachinePools that pin it no longer work, see https://docs.lodia.io/guides/rotate-cluster-ca/#after-the-rotation"
	if message := readyMessage(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted); message != want {
		t.Errorf("Completed says %q, want %q", message, want)
	}
	if at := freshRotation(t, o).Status.CompletionTime; at == nil || !at.Time.Equal(clock.Now().Truncate(time.Second)) {
		t.Errorf("completionTime is %v, want the time of the run after Tenant's report, %s", at, clock.Now())
	}
	versions, _ := resourceVersions(t, cp)
	clock.SetTime(clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	if again, _ := resourceVersions(t, cp); !maps.Equal(again, versions) {
		t.Error("a run after the end wrote a Secret")
	}
}

func TestARotationOfTheClusterCAEndsAcrossEachStopOfTheOperator(t *testing.T) {
	for _, rest := range []bool{false, true} {
		name := fmt.Sprintf("cluster-stopped-%t", rest)
		writes := rotateClusterRefusing(t, name, 0, rest)
		for nth := 1; nth <= writes; nth++ {
			t.Run(fmt.Sprintf("write %d, and the rest of the run: %t", nth, rest), func(t *testing.T) {
				t.Parallel()
				rotateClusterRefusing(t, name+"-"+strconv.Itoa(nth), nth, rest)
			})
		}
	}
}

func rotateClusterRefusing(t *testing.T, namespace string, nth int, rest bool) int {
	t.Helper()
	cp, r, clock := clusterTenant(t, namespace)
	first := readClusterCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0, ofClusterCA)
	writes := 0
	r.Client = refusingNth{Client: controller, writes: &writes, nth: nth, rest: rest && nth > 0}
	told := [][]*x509.Certificate{first.bundle}
	for p := 1; ; p++ {
		if p > 20 {
			t.Fatal("the rotation did not end in 20 runs")
		}
		if now := time.Now(); now.After(clock.Now()) {
			clock.SetTime(now)
		}
		previous := writes
		_, err := attempt(t, r, cp)
		if err != nil && (nth <= previous || nth > writes) {
			t.Fatalf("run %d failed though it refused no write: %v", p, err)
		}
		if rest && writes >= nth {
			r.Client = refusingNth{Client: controller, writes: &writes}
		}
		s := readClusterCAs(t, cp)
		for _, name := range []string{"dev-ca-bundle", "dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig"} {
			told = append(told, certificatesIn(t, cp, name, lodiav1alpha1.CACertKey))
		}
		for _, trusted := range told {
			expectAccepted(t, cp, clock, fmt.Sprintf("after run %d", p), trusted...)
		}
		if !containsCert(s.bundle, first.ca) {
			if len(s.replaced) != 0 {
				t.Errorf("after run %d the bundle has lost the old cluster CA, which dev-cakey-cluster still records", p)
			}
			if err != nil {
				continue
			}
			reportClusterCATaken(t, cp)
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			return writes
		}
		if err == nil && !s.ca.Equal(first.ca) {
			reportClusterCATaken(t, cp)
			clock.SetTime(time.Now().Add(clusterDrain))
		}
	}
}

func TestTheFifthRotationCutsOffWhoeverFollowedNoneOfTheFourBefore(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-rotations")
	cas := []*x509.Certificate{readClusterCAs(t, cp).ca}
	for n := 1; n <= 5; n++ {
		s := clusterEnded(t, r, clock, cp, newRotation(t, cp, "rotate-"+strconv.Itoa(n), 0, ofClusterCA))
		cas = append(cas, s.ca)
		if len(s.links) != min(n, 4) {
			t.Errorf("after rotation %d dev-cakey-cluster holds %d links, want %d", n, len(s.links), min(n, 4))
		}
		for i, ca := range cas {
			refused, want := refusedBy(t, cp, clock.Now(), ca), []string(nil)
			if n-i > 4 {
				want = allClusterLeaves
			}
			if !slices.Equal(refused, want) {
				t.Errorf("after rotation %d who trusts CA %d alone refuses %v, want %v", n, i, refused, want)
			}
		}
	}
}

func TestAKonnectivityServerThatReadsItsCertificateOnceKeepsTheOldClusterCAUntilItHasRestarted(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-konnectivity")
	first := readClusterCAs(t, cp)
	fresh := freshControlPlane(t, cp)
	fresh.Spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: "v0.37.2"}}
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, cp, "rotate", 0, ofClusterCA)
	clusterBegun(t, r, clock, cp, o)
	reportClusterCATaken(t, cp)
	clock.SetTime(time.Now().Add(clusterDrain))
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); !containsCert(s.bundle, first.ca) {
		t.Fatal("the old cluster CA has left while konnectivity-server shows its certificate")
	}
	if message, want := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting), "the old cluster CA leaves dev-ca-bundle once every server of the control plane shows a certificate of the new one, and the tenant has it"; message != want {
		t.Errorf("before the restart the object says %q, want %q", message, want)
	}
	stamp := secretOf(t, cp, "dev-konnectivity-server").Annotations[lodiav1alpha1.RestartTimeAnnotation]
	reportComponents(t, cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1", "restartTime": stamp}})
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); containsCert(s.bundle, first.ca) {
		t.Error("the old cluster CA stays though every API server has restarted")
	}
}

const (
	replaceClusterCA = "; put the newest copy of dev-cakey-cluster back, or have a CredentialRotation of the cluster CA with ifLost Replace, which cuts off every node and kubeconfig "
	clusterCALost    = "missing or unreadable CA key: cluster" + replaceClusterCA
	seeRunbook       = ", see https://docs.lodia.io/runbooks/ca-key/"
	noneYet          = "the key of the old cluster CA is lost; replace no node and no kubeconfig "
	noteLost         = "every certificate verifies and is valid beyond its renewal time; the key of the old cluster CA is lost: "
	noteNoneYet      = "every node and every kubeconfig has to be replaced, but none yet"
	seeClusterCA     = ", see https://docs.lodia.io/guides/rotate-cluster-ca/#when-the-key-is-lost"
)

func loseClusterKey(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, cost string, more ...string) {
	t.Helper()
	deleteSecrets(t, cp, append([]string{"dev-cakey-cluster"}, more...)...)
	pass(t, r, clock, cp)
	expectCAMissing(t, cp, clusterCALost+cost+seeRunbook)
}

func prepared(t *testing.T, r *pki.Part, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) time.Time {
	t.Helper()
	clusterBegun(t, r, clock, cp, o)
	reportClusterCATaken(t, cp)
	pass(t, r, clock, cp)
	since := sinceOn(t, secretOf(t, cp, "dev-cakey-cluster"))
	clock.SetTime(since)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	return since
}

func expectPrepared(t *testing.T, o *lodiav1alpha1.CredentialRotation, since time.Time, cut string) {
	t.Helper()
	want := "set spec.health.holdControllerManager to false, then replace every node that joined before " + stampOf(since) + ", and every kubeconfig from before it: " + cut + seeClusterCA
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared); message != want {
		t.Errorf("Prepared says %q, want %q", message, want)
	}
}

func expectCutOff(t *testing.T, o *lodiav1alpha1.CredentialRotation, before time.Time) {
	t.Helper()
	want := "every node that joined before " + stampOf(before) + " and was not replaced is cut off, and so are kubeconfigs, join commands and MachinePools from before it" + seeClusterCA
	if message := readyMessage(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted); message != want {
		t.Errorf("Completed says %q, want %q", message, want)
	}
}

func cutOn(at time.Time) string {
	return "on " + stampOf(at) + " they are cut off"
}

func TestWithoutItsKeyTheOldClusterCAServesUntilTheGraceIsOver(t *testing.T) {
	for _, loss := range []struct {
		name  string
		names []string
	}{{"key", nil}, {"key-and-bundle", []string{"dev-ca-bundle"}}} {
		t.Run(loss.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := clusterTenant(t, "cluster-lost-"+loss.name)
			first, stamp := readClusterCAs(t, cp), servingStamp(t, cp)
			loseClusterKey(t, r, clock, cp, "not replaced within 30 days", loss.names...)
			o := newRotation(t, cp, "rotate", 0, ofClusterCA, replacing, withoutGrace)
			says := func(when, message string, end time.Time) {
				t.Helper()
				if got := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); got != message {
					t.Errorf("%s the object says %q, want %q", when, got, message)
				}
				if got := freshRotation(t, o).Status.GraceEndTime; (got == nil) != end.IsZero() || got != nil && !got.Time.Equal(end) {
					t.Errorf("%s graceEndTime is %v, want %s", when, got, end)
				}
			}
			notes := func(when, note string) {
				t.Helper()
				if c := certificatesReady(t, cp); c.Status != metav1.ConditionTrue || c.Message != noteLost+note+seeClusterCA {
					t.Errorf("%s CertificatesReady is %s: %q, want %q", when, c.Status, c.Message, noteLost+note+seeClusterCA)
				}
			}
			serves := func(when string) {
				t.Helper()
				expectClusterLeaves(t, cp, when, first.ca, allClusterLeaves...)
				expectAccepted(t, cp, clock, when, first.ca)
			}

			b := clusterBegun(t, r, clock, cp, o)
			if len(b.links) != 0 || !containsCert(b.replaced, first.ca) || !containsCert(b.bundle, first.ca) {
				t.Fatalf("dev-cakey-cluster holds %d links and records %v beside the bundle %v, want no link and the lost CA", len(b.links), subjects(b.replaced), subjects(b.bundle))
			}
			serves("after the first write")
			says("before the tenant has the bundle", noneYet+"yet: a date follows once the tenant has dev-ca-bundle"+tenantBehind, time.Time{})
			notes("before the tenant has the bundle", noteNoneYet)

			reportClusterCATaken(t, cp)
			pass(t, r, clock, cp)
			since := sinceOn(t, secretOf(t, cp, "dev-cakey-cluster"))
			if want := clock.Now().Add(15 * time.Minute).UTC().Truncate(time.Second); !since.Equal(want) {
				t.Errorf("the owner can begin at %s, want a quarter of an hour after the tenant has the bundle, %s", since, want)
			}
			end := since.Add(month)
			says("in the quarter of an hour", noneYet+"before "+stampOf(since)+": a node that joins earlier may trust the old one alone", end)
			notes("in the quarter of an hour", noteNoneYet)

			clock.SetTime(since)
			reconcileOnce(t, r, cp)
			expectPrepared(t, o, since, cutOn(end))
			notes("at the beginning of the grace", "replace every node that joined before "+stampOf(since)+", and every kubeconfig from before it, "+cutOn(end))
			clock.SetTime(end.Add(-time.Second))
			if result := reconcileOnce(t, r, cp); result.RequeueAfter > time.Second {
				t.Errorf("a run a second before the grace is over asks for the next in %s", result.RequeueAfter)
			}
			serves("a second before the grace is over")
			if got := servingStamp(t, cp); got != stamp {
				t.Errorf("the stamp of dev-apiserver-serving moved to %s before the new cluster CA signs", got)
			}

			clock.SetTime(end)
			reconcileOnce(t, r, cp)
			expectClusterLeaves(t, cp, "once the grace is over", b.ca, allClusterLeaves...)
			expectAccepted(t, cp, clock, "once the grace is over", b.ca)
			if refused := refusedBy(t, cp, clock.Now(), first.ca); !slices.Equal(refused, allClusterLeaves) {
				t.Errorf("who trusts the lost cluster CA alone still accepts all but %v", refused)
			}
			if got := servingStamp(t, cp); got != stampOf(end) {
				t.Errorf("dev-apiserver-serving has the stamp %s, want the time of the run, %s, for which the API servers restart", got, stampOf(end))
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
			reconcileOnce(t, r, cp)
			if s := readClusterCAs(t, cp); len(s.replaced) != 0 || containsCert(s.bundle, first.ca) {
				t.Errorf("the lost cluster CA stays in the bundle: %v", subjects(s.bundle))
			}
			reportClusterCATaken(t, cp)
			reconcileOnce(t, r, cp)
			expectCutOff(t, o, since)
		})
	}
}

func TestAClusterCALostWithAllThatTellsItSignsAtOnce(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-lost-all")
	loseClusterKey(t, r, clock, cp, "at once, since dev-ca-bundle and the components' kubeconfigs are lost, too", "dev-ca-bundle", "dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig")
	o := newRotation(t, cp, "rotate", 0, ofClusterCA, replacing, withoutGrace)
	b := clusterBegun(t, r, clock, cp, o)
	expectClusterLeaves(t, cp, "in the first run", b.ca, allClusterLeaves...)
	if len(b.replaced) != 0 || len(b.bundle) != 1 || b.key.Data["rotation-grace-seconds"] != nil {
		t.Errorf("dev-cakey-cluster records %v beside the bundle %v, want the new cluster CA alone and no grace", subjects(b.replaced), subjects(b.bundle))
	}
	reportClusterCATaken(t, cp)
	clock.SetTime(clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	expectCutOff(t, o, b.ca.NotBefore.Add(certs.Backdate))
}

func TestAClusterCALostUntilTheServingCertificateHasEndedCutsOffAtOnce(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-lost-ended")
	loseClusterKey(t, r, clock, cp, "not replaced within 30 days")
	clock.SetTime(parseTLS(t, secretOf(t, cp, "dev-apiserver-serving")).Cert.NotAfter.Add(-15 * time.Minute))
	reconcileOnce(t, r, cp)
	expectCAMissing(t, cp, clusterCALost+"at once, since dev-apiserver-serving is lost or has ended, too"+seeRunbook)
}

func TestALostClusterCAIsReplacedOnceTheRefusedWriteOfTheNewOneGoesThrough(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-replacement-refused")
	loseClusterKey(t, r, clock, cp, "not replaced within 30 days")
	o := newRotation(t, cp, "replaces", 0, ofClusterCA, replacing)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-cluster"}
	reconcileFails(t, r, cp)
	reconcileFails(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	r.Client = controller
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); len(s.replaced) != 1 || len(s.bundle) != 2 {
		t.Errorf("once the write goes through, dev-cakey-cluster records %v, and the bundle holds %v, want the lost CA beside the new one", subjects(s.replaced), subjects(s.bundle))
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
}

func TestOnlyTheObjectUnderWayLowersTheGraceOfALostClusterCAUntilItIsGone(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-grace")
	loseClusterKey(t, r, clock, cp, "not replaced within 30 days")
	waits := newRotation(t, cp, "waits", 0, ofClusterCA)
	reconcileOnce(t, r, cp)
	first := newRotation(t, cp, "first", 0, ofClusterCA, replacing, withoutGrace)
	since := prepared(t, r, clock, cp, first)
	graceIs := func(when string, want time.Duration) {
		t.Helper()
		reconcileOnce(t, r, cp)
		if got := string(secretOf(t, cp, "dev-cakey-cluster").Data["rotation-grace-seconds"]); got != strconv.Itoa(int(want/time.Second)) {
			t.Errorf("%s the grace is %s seconds, want %s", when, got, want)
		}
	}
	lowerGrace(t, first, 24*60*60)
	graceIs("once its object names a day", day)
	if end := freshRotation(t, first).Status.GraceEndTime; !end.Time.Equal(since.Add(day)) {
		t.Errorf("graceEndTime is %s, want %s", end, since.Add(day))
	}
	now := newRotation(t, cp, "now", 0, ofClusterCA, replacing)
	graceIs("while another object waits with 0", day)
	expectRotation(t, now, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	if err := k8s.Delete(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	graceIs("while an object without ifLost waits and the first is gone", day)
	newRotation(t, cp, "hour", 3600, ofClusterCA, replacing)
	graceIs("while another object waits with an hour and the first is gone", day)
	saysReplace(t, waits, func(s *lodiav1alpha1.CredentialRotationSpec) { s.GracePeriodSeconds = new(int64(0)) })
	graceIs("once the object that waits says Replace and 0", 0)
	s := readClusterCAs(t, cp)
	expectClusterLeaves(t, cp, "at the grace of 0", s.ca, allClusterLeaves...)
}

func TestAnObjectWithoutIfLostGetsARotationOfItsOwnAfterTheOneThatReplacesALostClusterCA(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-if-lost")
	newRotation(t, cp, "under-way", 0, ofClusterCA)
	pass(t, r, clock, cp)
	waits := newRotation(t, cp, "waits", 0, ofClusterCA)
	pass(t, r, clock, cp)
	loseClusterKey(t, r, clock, cp, "not replaced within 30 days")
	want := "Secret dev-cakey-cluster is lost: put its newest copy back, or set ifLost to Replace, which cuts off every node and kubeconfig not replaced within 30 days" + seeRunbook
	if message := readyMessage(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object without ifLost says %q, want %q", message, want)
	}
	replaces := newRotation(t, cp, "replaces", 0, ofClusterCA, replacing, withoutGrace)
	clock.SetTime(prepared(t, r, clock, cp, replaces).Add(month))
	for range 2 {
		reconcileOnce(t, r, cp)
	}
	reportClusterCATaken(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, replaces, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	expectRotation(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); !slices.Equal(uidsOn(s.key), []types.UID{waits.UID}) || len(s.links) != 1 {
		t.Errorf("after that dev-cakey-cluster names %v and holds %d links, want the object without ifLost, and one link", uidsOn(s.key), len(s.links))
	}
}

func reissue(t *testing.T, cp *lodiav1alpha1.ControlPlane, ca *corev1.Secret, name string, at time.Time, lifetime time.Duration, change func(*certs.Profile)) {
	t.Helper()
	leaf := parseTLS(t, secretOf(t, cp, name)).Cert
	p := certs.Profile{CommonName: leaf.Subject.CommonName, DNSNames: leaf.DNSNames, IPAddresses: leaf.IPAddresses, Usages: leaf.ExtKeyUsage}
	change(&p)
	next, err := parseTLS(t, ca).Issue(p, at, lifetime)
	if err != nil {
		t.Fatal(err)
	}
	updateSecret(t, cp, name, func(s *corev1.Secret) {
		s.Data = map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, next.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, next.Key)}
	})
}

func TestACertificateThatCannotWaitForTheGraceIsSignedByTheNewClusterCAAlone(t *testing.T) {
	const serving, konnectivity = "dev-apiserver-serving", "dev-konnectivity-server"
	kept := func(names ...string) []string {
		return slices.DeleteFunc(slices.Clone(allClusterLeaves), func(name string) bool { return slices.Contains(names, name) })
	}
	theClientsEnd := func(since time.Time) string { return cutOn(since.Add(165 * time.Minute)) }
	for _, c := range []struct {
		name   string
		happen func(t *testing.T, cp *lodiav1alpha1.ControlPlane, old *corev1.Secret, since time.Time) (at time.Time)
		signed []string
		before func(since time.Time) string
		after  func(since time.Time) string
	}{
		{"it ends", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, old *corev1.Secret, since time.Time) time.Time {
			t.Helper()
			reissue(t, cp, old, "dev-tunnel-serving", since, 2*time.Hour, func(*certs.Profile) {})
			reissue(t, cp, old, "dev-apiserver-kubelet-client", since, 3*time.Hour, func(*certs.Profile) {})
			return since.Add(105 * time.Minute)
		}, []string{"dev-tunnel-serving"}, theClientsEnd, theClientsEnd},
		{"it is lost", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *corev1.Secret, since time.Time) time.Time {
			t.Helper()
			deleteSecrets(t, cp, serving)
			return since
		}, []string{serving}, nil, func(time.Time) string {
			return "they are cut off already, since dev-apiserver-serving is of the new CA alone"
		}},
		{"the endpoint moves", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *corev1.Secret, since time.Time) time.Time {
			t.Helper()
			applyStatus(t, cp, map[string]any{"endpoint": map[string]any{
				"apiServer": hostPort(apiHost, 443), "konnectivity": hostPort("moved.example.com", 443), "inCluster": hostPort(lodiav1alpha1.DefaultAdvertiseAddress, 6443), "tunnel": hostPort(tunnelHost, 443),
			}})
			return since
		}, []string{konnectivity}, nil, func(since time.Time) string {
			return cutOn(since.Add(month)) + ", and logs, exec and webhooks may fail on them already"
		}},
		{"another release gives it more names", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, old *corev1.Secret, since time.Time) time.Time {
			t.Helper()
			reissue(t, cp, old, serving, since, 365*day, func(p *certs.Profile) {
				p.DNSNames = slices.DeleteFunc(p.DNSNames, func(name string) bool { return name == "kubernetes" })
			})
			return since
		}, nil, nil, func(since time.Time) string { return cutOn(since.Add(month)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := clusterTenant(t, "cluster-wait-"+strings.ReplaceAll(c.name, " ", "-"))
			old, first := secretOf(t, cp, "dev-cakey-cluster"), readClusterCAs(t, cp)
			loseClusterKey(t, r, clock, cp, "not replaced within 30 days")
			o := newRotation(t, cp, "rotate", 0, ofClusterCA, replacing, withoutGrace)
			since := prepared(t, r, clock, cp, o)
			stamp, at := servingStamp(t, cp), c.happen(t, cp, old, since)
			if c.before != nil {
				clock.SetTime(at.Add(-time.Second))
				reconcileOnce(t, r, cp)
				expectClusterLeaves(t, cp, "a second before", first.ca, allClusterLeaves...)
				expectPrepared(t, o, since, c.before(since))
			}
			clock.SetTime(at)
			reconcileOnce(t, r, cp)
			s := readClusterCAs(t, cp)
			expectClusterLeaves(t, cp, "after it", s.ca, c.signed...)
			expectClusterLeaves(t, cp, "after it", first.ca, kept(c.signed...)...)
			if slices.Contains(c.signed, serving) {
				stamp = stampOf(at)
			}
			if got := servingStamp(t, cp); got != stamp {
				t.Errorf("after it dev-apiserver-serving has the stamp %q, want %q", got, stamp)
			}
			expectPrepared(t, o, since, c.after(since))
		})
	}
}

func TestTheKeyOfTheOldClusterCAPutBackInTheMiddleHealsIt(t *testing.T) {
	for _, signed := range []bool{false, true} {
		t.Run(fmt.Sprintf("the new one has signed: %t", signed), func(t *testing.T) {
			t.Parallel()
			cp, r, clock := clusterTenant(t, fmt.Sprintf("cluster-healed-%t", signed))
			copied, first := secretOf(t, cp, "dev-cakey-cluster"), readClusterCAs(t, cp)
			loseClusterKey(t, r, clock, cp, "not replaced within 30 days")
			o := newRotation(t, cp, "rotate", 0, ofClusterCA, replacing, withoutGrace)
			prepared(t, r, clock, cp, o)
			between := readClusterCAs(t, cp).ca
			if signed {
				deleteSecrets(t, cp, "dev-apiserver-serving")
				reconcileOnce(t, r, cp)
				expectClusterLeaves(t, cp, "with the certificate lost", between, "dev-apiserver-serving")
			}
			deleteSecrets(t, cp, "dev-cakey-cluster")
			putBack(t, cp, copied)
			clock.SetTime(time.Now())
			reconcileOnce(t, r, cp)
			expectClusterLeaves(t, cp, "with its key back", first.ca, allClusterLeaves...)
			expectAccepted(t, cp, clock, "with its key back", first.ca)
			if s := readClusterCAs(t, cp); !s.ca.Equal(first.ca) || !containsCert(s.bundle, between) {
				t.Errorf("dev-cakey-cluster holds %s beside %v, want the CA of the copy beside the one that who joined meanwhile trusts", s.ca.Subject.CommonName, subjects(s.replaced))
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); message != recordLost {
				t.Errorf("RecordLost says %q, want %q", message, recordLost)
			}
			reportClusterCATaken(t, cp)
			clock.SetTime(time.Now().Add(clusterDrain))
			reconcileOnce(t, r, cp)
			if s := readClusterCAs(t, cp); len(s.replaced) != 0 || containsCert(s.bundle, between) {
				t.Errorf("the cluster CA between them stays in the bundle: %v", subjects(s.bundle))
			}
			reportClusterCATaken(t, cp)
			if s := clusterEnded(t, r, clock, cp, newRotation(t, cp, "again", 0, ofClusterCA)); len(s.links) != 1 {
				t.Errorf("the next rotation has %d links, want one", len(s.links))
			}
			expectAccepted(t, cp, clock, "after the next rotation", first.ca)
		})
	}
}

func TestAnOldCopyOfTheClusterCAAfterTheEndIsRefused(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-copy-end")
	copied := secretOf(t, cp, "dev-cakey-cluster")
	newest := clusterEnded(t, r, clock, cp, newRotation(t, cp, "rotate", 0, ofClusterCA))
	deleteSecrets(t, cp, "dev-cakey-cluster")
	putBack(t, cp, copied)
	before := namespaceSecrets(t, cp.Namespace)
	reconcileOnce(t, r, cp)
	expectCAMissing(t, cp, clusterCALost+"not replaced within 30 days"+seeRunbook)
	if after := namespaceSecrets(t, cp.Namespace); !maps.Equal(before, after) {
		t.Errorf("a run beside an old copy of the cluster CA wrote: %v, then %v", before, after)
	}
	deleteSecrets(t, cp, "dev-cakey-cluster")
	putBack(t, cp, newest.key)
	reconcileOnce(t, r, cp)
	expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestBeforeTheFirstEtcdANewClusterCAStandsAlone(t *testing.T) {
	for _, old := range []string{"whole", "without-its-key", "in-the-middle-of-a-rotation"} {
		t.Run(old, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := clusterTenant(t, "cluster-first-"+old)
			first := readClusterCAs(t, cp)
			begins := func() *pki.Answered {
				t.Helper()
				if now := time.Now(); now.After(clock.Now()) {
					clock.SetTime(now)
				}
				return attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
			}
			switch old {
			case "without-its-key":
				deleteSecrets(t, cp, "dev-cakey-cluster")
				begins()
				if c := certificatesReady(t, cp); c.Reason != lodiav1alpha1.ReasonCAMissing || strings.Contains(c.Message, "every node") {
					t.Errorf("CertificatesReady is %s: %q, want CAMissing without a word of the nodes, since there are none", c.Reason, c.Message)
				}
			case "in-the-middle-of-a-rotation":
				before := newRotation(t, cp, "before", 0, ofClusterCA)
				reconcileOnce(t, r, cp)
				if first = readClusterCAs(t, cp); len(first.replaced) != 1 {
					t.Fatalf("dev-cakey-cluster records %v, want one CA beside its own", subjects(first.replaced))
				}
				if err := k8s.Delete(t.Context(), before); err != nil {
					t.Fatal(err)
				}
				clock.SetTime(clock.Now().Add(time.Minute))
			}
			o := newRotation(t, cp, "rotate", 0, ofClusterCA)
			answered := begins()
			s := readClusterCAs(t, cp)
			if s.ca.Equal(first.ca) || len(s.links)+len(s.replaced) != 0 || len(s.bundle) != 1 || !s.bundle[0].Equal(s.ca) || s.key.Data["rotation-grace-seconds"] != nil {
				t.Errorf("dev-cakey-cluster holds %s with %d links beside %v, and the bundle %v, want a new cluster CA alone", s.ca.Subject.CommonName, len(s.links), subjects(s.replaced), subjects(s.bundle))
			}
			expectClusterLeaves(t, cp, "in the first run", s.ca, allClusterLeaves...)
			for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig"} {
				if held := certificatesIn(t, cp, name, lodiav1alpha1.CACertKey); len(held) != 1 || !held[0].Equal(s.ca) {
					t.Errorf("%s trusts %v", name, subjects(held))
				}
			}
			if issued := answered.Answer.ClusterCAIssued; clock.Now().Sub(issued).Abs() > time.Second {
				t.Errorf("the run answers that the cluster CA is of %s, want %s", issued, clock.Now())
			}
			next := newRotation(t, cp, "next", 0, ofClusterCA)
			begins()
			if uids := uidsOn(readClusterCAs(t, cp).key); !slices.Equal(uids, []types.UID{o.UID}) {
				t.Errorf("before the first object is Completed dev-cakey-cluster names %v, want that one alone", uids)
			}
			expectRotation(t, next, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
			reportClusterCATaken(t, cp)
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
		})
	}
}

func TestTheRunThatCannotWriteTheBundleOfANewClusterCANamesNoTimeForTheFirstEtcd(t *testing.T) {
	cp, r, _ := clusterTenant(t, "cluster-first-refused")
	first := readClusterCAs(t, cp).ca
	newRotation(t, cp, "rotate", 0, ofClusterCA)
	r.Client = failingApply{Client: controller, secret: "dev-ca-bundle"}
	answered := answer(t, r, freshControlPlane(t, cp), pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true}, &pki.Memory{})
	if issued := answered.Answer.ClusterCAIssued; readClusterCAs(t, cp).ca.Equal(first) || !issued.IsZero() {
		t.Errorf("dev-cakey-cluster holds %s beside a bundle that trusts %s, and the run answers that the cluster CA is of %s, want a new CA and no time", readClusterCAs(t, cp).ca.Subject.CommonName, first.Subject.CommonName, issued)
	}
}

func TestTheOldClusterCALeavesNextWhileAWriteIsOwed(t *testing.T) {
	for _, owed := range []struct {
		secret   string
		replaced int
	}{{"dev-cakey-cluster", 1}, {"dev-ca-bundle", 0}} {
		t.Run(owed.secret, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := clusterTenant(t, "owed-"+owed.secret)
			o := newRotation(t, cp, "rotate", 0, ofClusterCA)
			clusterBegun(t, r, clock, cp, o)
			reportClusterCATaken(t, cp)
			clock.SetTime(time.Now().Add(clusterDrain))
			r.Client = failingApply{Client: controller, secret: owed.secret}
			reconcileFails(t, r, cp)
			if s := readClusterCAs(t, cp); len(s.replaced) != owed.replaced || len(s.bundle) != 2 {
				t.Fatalf("the run did not stop at the write of %s: the record names %v, and the bundle holds %v", owed.secret, subjects(s.replaced), subjects(s.bundle))
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != "the old cluster CA leaves dev-ca-bundle next" {
				t.Errorf("Completing says %q, want the write still owed", message)
			}
		})
	}
}

func TestBeforeTheFirstEtcdANewClusterCASaysNothingOfALostKey(t *testing.T) {
	cp, r, _ := clusterTenant(t, "cluster-first-owed")
	o := newRotation(t, cp, "rotate", 0, ofClusterCA)
	r.Client = failingApply{Client: controller, secret: "dev-ca-bundle"}
	answer(t, r, freshControlPlane(t, cp), pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true}, &pki.Memory{})
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != "the old cluster CA leaves dev-ca-bundle next" {
		t.Errorf("Completing says %q, want the bundle's write still owed", message)
	}
}

func TestARotationOfTheClusterCAGoesOnWhileTheClientCAIsLost(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-client-lost")
	deleteSecrets(t, cp, "dev-cakey-client")
	pass(t, r, clock, cp)
	o := newRotation(t, cp, "rotate", 0, ofClusterCA)
	clusterBegun(t, r, clock, cp, o)
	reportClusterCATaken(t, cp)
	clock.SetTime(time.Now().Add(clusterDrain))
	reconcileOnce(t, r, cp)
	if s := readClusterCAs(t, cp); len(s.replaced) != 0 || len(s.bundle) != 1 {
		t.Errorf("the record still names %v, and the bundle holds %v", subjects(s.replaced), subjects(s.bundle))
	}
	expectKubeconfigsTrustTheBundle(t, cp, "once the old cluster CA has left")
	const want = "the old cluster CA has left dev-ca-bundle, and the rotation ends once the tenant has that" + tenantBehind
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != want {
		t.Errorf("Completing says %q, want %q", message, want)
	}
}

func TestTheComponentsFollowTheClusterCAWhileTheKeysOfBothAreLost(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-and-client-lost")
	deleteSecrets(t, cp, "dev-cakey-client", "dev-cakey-cluster", "dev-scheduler-kubeconfig")
	clusterBegun(t, r, clock, cp, newRotation(t, cp, "rotate", 3600, ofClusterCA, replacing))
	expectKubeconfigsTrustTheBundle(t, cp, "with a new cluster CA beside the lost one")
	if s := secretsOf(t, cp)["dev-scheduler-kubeconfig"]; s != nil {
		t.Error("without the client CA's key the scheduler gets a kubeconfig")
	}
}

func expectKubeconfigsTrustTheBundle(t *testing.T, cp *lodiav1alpha1.ControlPlane, when string) {
	t.Helper()
	secrets := secretsOf(t, cp)
	bundle := secrets["dev-ca-bundle"].Data[lodiav1alpha1.CACertKey]
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"} {
		if secrets[name] == nil {
			continue
		}
		kubeconfig, err := clientcmd.Load(secrets[name].Data[lodiav1alpha1.KubeconfigKey])
		if err != nil {
			t.Fatal(err)
		}
		for _, cluster := range kubeconfig.Clusters {
			trusts := secrets[name].Data[lodiav1alpha1.CACertKey]
			if cluster.CertificateAuthority == "" {
				trusts = cluster.CertificateAuthorityData
			}
			if !bytes.Equal(trusts, bundle) {
				t.Errorf("%s %s trusts other cluster CAs than dev-ca-bundle holds", when, name)
			}
		}
	}
}

func TestARotationOfTheClusterCASaysWhatKeepsTheTenantFromTheBundle(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-behind")
	o := newRotation(t, cp, "rotate", 0, ofClusterCA)
	clusterBegun(t, r, clock, cp, o)
	clock.SetTime(time.Now().Add(clusterDrain))
	reconcileOnce(t, r, cp)
	says := func(when, want string) {
		t.Helper()
		reconcileOnce(t, r, cp)
		want = "the old cluster CA leaves dev-ca-bundle once the tenant has the new one" + want
		if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != want {
			t.Errorf("%s the object says %q, want %q", when, message, want)
		}
	}
	next := newRotation(t, cp, "next", 0, ofClusterCA)
	says("before the controller manager has restarted for the bundle", tenantBehind)
	condition := func(kind, reason string) {
		t.Helper()
		applyStatusAs(t, cp, "test/"+kind, map[string]any{"conditions": []any{map[string]any{
			"type": kind, "status": "True", "reason": reason, "message": "", "lastTransitionTime": stampOf(clock.Now()),
		}}})
	}
	condition(lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ReasonRefused)
	says("while the tenant refuses an object, too,", tenantBehind)
	reportComponents(t, cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1"}, "controllerManager": map[string]any{"restartTime": bundleStamp(t, cp)}})
	says("once the controller manager has", tenantBehind+", or the log of Deployment dev-kube-controller-manager names the webhook or the policy of the tenant that refuses kube-root-ca.crt in kube-system")
	condition(lodiav1alpha1.ConditionControllerManagerHeld, lodiav1alpha1.ReasonHeld)
	says("while the controller manager is held", "; its kube-root-ca.crt waits for the controller manager, which is held: ControllerManagerHeld of ControlPlane dev says why")
	expectRotation(t, next, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
}

func TestCertificatesReadyNamesEachRotationThatNoObjectDrives(t *testing.T) {
	cp, r, clock := clusterTenant(t, "cluster-unattended")
	objects := []*lodiav1alpha1.CredentialRotation{newRotation(t, cp, "cluster", 0, ofClusterCA), newRotation(t, cp, "client", 0)}
	pass(t, r, clock, cp)
	for _, o := range objects {
		if err := k8s.Delete(t.Context(), o); err != nil {
			t.Fatal(err)
		}
	}
	reconcileOnce(t, r, cp)
	want := "every certificate verifies and is valid beyond its renewal time; a rotation of the cluster CA that no CredentialRotation drives runs to its end; a rotation of the client CA that no CredentialRotation drives runs to its end"
	if c := certificatesReady(t, cp); c.Status != metav1.ConditionTrue || c.Message != want {
		t.Errorf("CertificatesReady is %s: %q, want True: %q", c.Status, c.Message, want)
	}
}
