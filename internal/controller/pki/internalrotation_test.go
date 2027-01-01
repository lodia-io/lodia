// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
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
	clocktesting "k8s.io/utils/clock/testing"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/volumewatch"
)

func ofInternalCAs(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential, s.GracePeriodSeconds = lodiav1alpha1.RotationCredentialInternalCAs, nil
}

type held map[string][]byte

type runningMember struct {
	generation       int
	ca, server, peer held
}

type runningAPIServer struct {
	etcdCA, etcdClient, frontProxy, tunnelCA held
	stamp                                    time.Time
}

type internalWorld struct {
	t       *testing.T
	cp      *lodiav1alpha1.ControlPlane
	r       *pki.Part
	clock   *clocktesting.FakePassiveClock
	named   int
	members []runningMember
	api     [2]runningAPIServer
	copied  held
	nodes   held
	since   time.Time
	trust   time.Time
	server  held
	refused map[string]bool
	held    string
	kubelet held
	late    bool
}

const (
	membersHeld    = "the members do not restart"
	apiServersHeld = "the API servers do not restart"
	nodesHeld      = "the nodes get no certificate"
	copyHeld       = "the tenant's copy is not written"
)

func newInternalWorld(t *testing.T, namespace string, members int) *internalWorld {
	t.Helper()
	w := &internalWorld{t: t, clock: clocktesting.NewFakePassiveClock(time.Now()), r: newReconciler(60 * day), members: make([]runningMember, members), refused: map[string]bool{}}
	w.r.Clock, w.r.SignerPropagation, w.r.CALifetime = w.clock, propagation, 30*365*day
	w.cp = controlPlaneAt(t, namespace, gatewayEndpoint())
	publishGatewayEndpoint(t, w.cp)
	reconcile(t, w.r, w.cp)
	w.server = w.read("dev-etcd-server-1")
	w.follow()
	return w
}

func (w *internalWorld) read(name string) held {
	w.t.Helper()
	return secretOf(w.t, w.cp, name).Data
}

func (w *internalWorld) follow() {
	w.t.Helper()
	secrets := secretsOf(w.t, w.cp)
	for name := range secrets {
		if g := etcdGeneration(name); g > w.named && len(generationOf(secrets, g)) == 5 {
			w.named = g
		}
	}
	for i := range w.api {
		w.api[i].etcdClient, w.api[i].frontProxy, w.api[i].tunnelCA = w.read("dev-apiserver-etcd-client"), w.read("dev-front-proxy-client"), w.read("dev-tunnel-ca")
		w.look("an API server has read its files again")
	}
	for i := len(w.members) - 1; i >= 0; i-- {
		if m := &w.members[i]; m.generation != w.named && w.held != membersHeld {
			of := generationOf(secrets, w.named)
			*m = runningMember{w.named, of["ca"], of["server"], of["peer"]}
			w.look(fmt.Sprintf("member %d has restarted for generation %d", i, w.named))
			if w.refused[membersApart] {
				w.members = slices.Repeat([]runningMember{*m}, len(w.members))
				w.look("a person has deleted the members, all at once")
			}
		}
	}
	if len(w.members) > 0 {
		etcdRuns(w.t, w.cp, contract.EtcdMembers{Generation: w.named, Ready: w.members[0].generation == w.named})
	}
	var stamp time.Time
	for _, name := range []string{"dev-front-proxy-ca", "dev-etcd-ca", "dev-tunnel-ca"} {
		stamp = later(stamp, contract.RestartTime(secrets[name].Annotations))
	}
	older, asked := w.kubelet, secrets["dev-etcd-ca"].Annotations[lodiav1alpha1.RestartTimeAnnotation]
	w.kubelet = w.read("dev-etcd-ca")
	for i := range w.api {
		mounted := w.kubelet
		if w.late && i > 0 {
			mounted = older
		}
		if w.api[i].stamp.Before(stamp) && w.held != apiServersHeld && string(mounted[volumewatch.TimeFile]) >= asked {
			w.api[i].stamp, w.api[i].etcdCA = stamp, mounted
			w.look("an API server has restarted")
		}
	}
	restarted := w.api[0].stamp
	if w.api[1].stamp.Before(restarted) {
		restarted = w.api[1].stamp
	}
	reportComponents(w.t, w.cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1", "restartTime": stampOf(restarted)}})
	if w.held != copyHeld {
		w.copied, w.trust = w.read("dev-front-proxy-ca"), later(stamp, contract.RestartTime(secrets["dev-client-ca"].Annotations))
	}
	addons := map[string]any{"trustTime": stampOf(w.trust)}
	if pair := w.read("dev-tunnel-client"); w.held != nodesHeld && contract.TunnelClientHash(pair) != contract.TunnelClientHash(w.nodes) {
		w.nodes, w.since = pair, w.clock.Now()
	}
	addons["tunnelClient"] = map[string]any{"hash": contract.TunnelClientHash(w.nodes), "since": stampOf(w.since)}
	applyStatusAs(w.t, w.cp, "test/world", map[string]any{"addons": addons})
	w.look("Tenant has written what the tenant holds")
}

func generationOf(secrets map[string]*corev1.Secret, g int) map[string]held {
	out := map[string]held{}
	for _, role := range contract.EtcdCertificateRoles() {
		if s := secrets[contract.EtcdCertificateSecretName("dev", role, g)]; s != nil {
			out[string(role)] = s.Data
		}
	}
	return out
}

func (w *internalWorld) accepts(what, when string, serverCert, serverTrusts, clientCert, clientTrusts held, host string) {
	w.t.Helper()
	pool := func(h held) *x509.CertPool {
		out := x509.NewCertPool()
		out.AppendCertsFromPEM(h[lodiav1alpha1.CACertKey])
		return out
	}
	pair := func(h held) []tls.Certificate {
		w.t.Helper()
		c, err := tls.X509KeyPair(h[lodiav1alpha1.TLSCertKey], h[lodiav1alpha1.TLSPrivateKeyKey])
		if err != nil {
			w.t.Fatalf("%s: %v", what, err)
		}
		return []tls.Certificate{c}
	}
	server := &tls.Config{Certificates: pair(serverCert), ClientCAs: pool(serverTrusts), ClientAuth: tls.RequireAndVerifyClientCert, Time: w.clock.Now, MinVersion: tls.VersionTLS12}
	client := &tls.Config{Certificates: pair(clientCert), RootCAs: pool(clientTrusts), ServerName: host, InsecureSkipVerify: clientTrusts == nil, Time: w.clock.Now, MinVersion: tls.VersionTLS12}
	if err := handshake(w.t.Context(), server, client); err != nil {
		if !w.refused[what] {
			w.t.Logf("%s: %s: %v", when, what, err)
		}
		w.refused[what] = true
	}
}

const (
	membersApart    = "etcd's members among themselves"
	apiServersApart = "an API server at etcd"
	lodiaApart      = "Lodia at etcd"
	extensionsApart = "an API server at an extension API server"
	nodesApart      = "a node at the tunnel"
)

func (w *internalWorld) look(when string) {
	w.t.Helper()
	service := "dev-etcd-client." + w.cp.Namespace + ".svc"
	for i, m := range w.members {
		if m.generation == 0 {
			return
		}
		for j, o := range w.members {
			if j != i {
				w.accepts(membersApart, when, m.peer, m.ca, o.peer, o.ca, "dev-etcd-"+strconv.Itoa(i)+".dev-etcd-peer."+w.cp.Namespace+".svc")
			}
		}
		for _, a := range w.api {
			if a.etcdCA != nil {
				w.accepts(apiServersApart, when, m.server, m.ca, a.etcdClient, a.etcdCA, service)
			}
		}
		if of := generationOf(secretsOf(w.t, w.cp), w.named); len(of) == 5 {
			w.accepts(lodiaApart, when, m.server, m.ca, of["client"], of["ca"], service)
		}
	}
	if w.nodes == nil || w.copied == nil {
		return
	}
	for _, a := range w.api {
		w.accepts(extensionsApart, when, w.server, w.copied, a.frontProxy, nil, "")
		w.accepts(nodesApart, when, w.server, a.tunnelCA, w.nodes, nil, "")
	}
}

func (w *internalWorld) pass(p int) {
	w.t.Helper()
	cp := freshControlPlane(w.t, w.cp)
	answered := run(w.t, w.r, cp)
	if answered.Err != nil {
		w.t.Logf("run %d: %v", p, answered.Err)
		return
	}
	if err := lay(w.t, w.r, cp, answered); err != nil {
		w.t.Fatal(err)
	}
	w.look(fmt.Sprintf("after run %d", p))
	w.clock.SetTime(later(w.clock.Now(), time.Now()).Add(propagation + 2*time.Second))
	w.follow()
}

func (w *internalWorld) completes(o *lodiav1alpha1.CredentialRotation, at map[int]func()) {
	w.t.Helper()
	for p := 1; p <= 30; p++ {
		if do := at[p]; do != nil {
			do()
		}
		if w.pass(p); freshRotation(w.t, o).Status.CompletionTime != nil && p > len(at) {
			return
		}
	}
	w.t.Fatalf("the rotation did not end in 30 runs: %+v", freshRotation(w.t, o).Status.Conditions)
}

type internalPair struct{ ca, bundle, pair string }

var internalPairs = []internalPair{
	{"etcd", "dev-etcd-ca", "dev-apiserver-etcd-client"},
	{"tunnel", "dev-tunnel-ca", "dev-tunnel-client"},
	{"front-proxy", "dev-front-proxy-ca", "dev-front-proxy-client"},
}

func (w *internalWorld) ends(o *lodiav1alpha1.CredentialRotation, before map[string]*corev1.Secret) {
	w.t.Helper()
	for _, c := range internalPairs {
		key := secretOf(w.t, w.cp, "dev-cakey-"+c.ca)
		own := parseTLS(w.t, key).Cert
		if key.Data["replaced.crt"] != nil || !slices.Equal(uidsOn(key), []types.UID{o.UID}) {
			w.t.Errorf("dev-cakey-%s names %v and still replaces %q", c.ca, uidsOn(key), key.Data["replaced.crt"])
		}
		if bundle := certificatesIn(w.t, w.cp, c.bundle, lodiav1alpha1.CACertKey); len(bundle) != 1 || !bundle[0].Equal(own) || own.Equal(parseTLS(w.t, before["dev-cakey-"+c.ca]).Cert) {
			w.t.Errorf("%s holds %v at the end, want a new CA alone", c.bundle, subjects(bundle))
		}
	}
	expectGenerations(w.t, w.cp, w.named)
	expectCertificatesReady(w.t, w.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	trusts := map[string]held{"dev-apiserver-etcd-client": w.members[0].ca, "dev-tunnel-client": w.api[0].tunnelCA, "dev-front-proxy-client": w.copied}
	for name, ca := range trusts {
		w.accepts(name+" from before", "at the end", w.server, ca, before[name].Data, nil, "")
		if !w.refused[name+" from before"] {
			w.t.Errorf("%s from before the rotation is accepted after its end", name)
		}
		delete(w.refused, name+" from before")
	}
	for i, a := range w.api {
		if trusted, err := certs.ParseCerts(a.etcdCA[lodiav1alpha1.CACertKey]); err != nil || slices.ContainsFunc(trusted, parseTLS(w.t, before["dev-cakey-etcd"]).Cert.Equal) {
			w.t.Errorf("API server %d still trusts the old etcd CA after the end: %v, %v", i, subjects(trusted), err)
		}
	}
}

func (w *internalWorld) expectRefused(want ...string) {
	w.t.Helper()
	if got := slices.Sorted(maps.Keys(w.refused)); !slices.Equal(got, want) {
		w.t.Errorf("in the rotation somebody refused %q, want %q", got, want)
	}
}

func TestARotationOfTheInternalCAsEndsAcrossEachStopOfTheOperator(t *testing.T) {
	for _, members := range []int{1, 3} {
		rotate := func(t *testing.T, nth int) int {
			t.Helper()
			w := newInternalWorld(t, fmt.Sprintf("internal-stopped-%d-%d", members, nth), members)
			before := secretsOf(t, w.cp)
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
			writes := 0
			w.r.Client = refusingNth{Client: controller, writes: &writes, nth: nth}
			w.completes(o, nil)
			w.ends(o, before)
			w.expectRefused()
			return writes
		}
		writes := rotate(t, 0)
		t.Logf("a rotation with %d members takes %d writes", members, writes)
		for nth := 1; nth <= writes; nth++ {
			t.Run(fmt.Sprintf("%d members, write %d", members, nth), func(t *testing.T) {
				t.Parallel()
				rotate(t, nth)
			})
		}
	}
}

func TestARotationOfTheInternalCAsWaitsForAnAPIServerWhoseKubeletIsLate(t *testing.T) {
	w := newInternalWorld(t, "internal-late-kubelet", 3)
	before := secretsOf(t, w.cp)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	w.late = true
	w.completes(o, map[int]func(){1: func() { w.held = membersHeld }, 5: func() { w.held = "" }})
	w.ends(o, before)
	w.expectRefused()
}

func TestTheOldFrontProxyCALeavesWithoutAWait(t *testing.T) {
	for i, linked := range []bool{true, false} {
		t.Run(fmt.Sprintf("linked=%t", linked), func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, fmt.Sprintf("internal-front-proxy-at-once-%d", i), 1)
			before := certificatesIn(t, w.cp, "dev-front-proxy-ca", lodiav1alpha1.CACertKey)
			if !linked {
				deleteSecrets(t, w.cp, "dev-cakey-front-proxy")
			}
			newRotation(t, w.cp, "rotate", 0, ofInternalCAs, replacing)
			if !linked {
				reconcileOnce(t, w.r, w.cp)
				w.follow()
			}
			for range 3 {
				reconcileOnce(t, w.r, w.cp)
			}
			if after := certificatesIn(t, w.cp, "dev-front-proxy-ca", lodiav1alpha1.CACertKey); len(after) != 1 || after[0].Equal(before[0]) {
				t.Errorf("after three runs in one moment the bundle holds %v, want a new CA alone", subjects(after))
			}
		})
	}
}

func TestARotationReplacesTheInternalCAsWhateverOfThemIsLost(t *testing.T) {
	type world = *internalWorld
	lose := func(names ...string) func(world, map[string]*corev1.Secret) {
		return func(w world, _ map[string]*corev1.Secret) { deleteSecrets(w.t, w.cp, names...) }
	}
	putBackOld := func(name string) func(world, map[string]*corev1.Secret) {
		return func(w world, before map[string]*corev1.Secret) {
			deleteSecrets(w.t, w.cp, name)
			putBack(w.t, w.cp, before[name])
		}
	}
	loseGenerations := func(names ...string) func(world, map[string]*corev1.Secret) {
		return func(w world, secrets map[string]*corev1.Secret) {
			for name := range secrets {
				if etcdGeneration(name) > 0 {
					names = append(names, name)
				}
			}
			deleteSecrets(w.t, w.cp, names...)
		}
	}
	due := func(w world, _ map[string]*corev1.Secret) {
		w.clock.SetTime(certs.RenewalTime(parseTLS(w.t, secretOf(w.t, w.cp, "dev-etcd-server-"+strconv.Itoa(w.named))).Cert))
	}
	for i, c := range []struct {
		name    string
		first   func(world, map[string]*corev1.Secret)
		at      map[int]func(world, map[string]*corev1.Secret)
		refused []string
	}{
		{"etcd's key", lose("dev-cakey-etcd"), nil, nil},
		{"the front proxy's key", lose("dev-cakey-front-proxy"), nil, nil},
		{"the tunnel's key", lose("dev-cakey-tunnel"), nil, nil},
		{"all three keys", lose("dev-cakey-etcd", "dev-cakey-front-proxy", "dev-cakey-tunnel"), nil, nil},
		{"etcd's key and bundle", lose("dev-cakey-etcd", "dev-etcd-ca"), nil, nil},
		{"etcd's key and every generation", loseGenerations("dev-cakey-etcd"), nil, []string{lodiaApart, apiServersApart, membersApart}},
		{"all that etcd has", loseGenerations("dev-cakey-etcd", "dev-etcd-ca", "dev-apiserver-etcd-client"), nil, []string{lodiaApart, apiServersApart, membersApart}},
		{"etcd's key, bundle and one certificate", lose("dev-cakey-etcd", "dev-etcd-ca", "dev-etcd-client-1"), nil, []string{lodiaApart, apiServersApart, membersApart}},
		{"the front proxy's key and bundle", lose("dev-cakey-front-proxy", "dev-front-proxy-ca"), nil, []string{extensionsApart}},
		{"the tunnel's key and bundle", lose("dev-cakey-tunnel", "dev-tunnel-ca"), nil, []string{nodesApart}},
		{"etcd's key in the middle", nil, map[int]func(world, map[string]*corev1.Secret){3: lose("dev-cakey-etcd")}, nil},
		{"the front proxy's key in the middle", nil, map[int]func(world, map[string]*corev1.Secret){2: lose("dev-cakey-front-proxy")}, nil},
		{"the tunnel's key in the middle", nil, map[int]func(world, map[string]*corev1.Secret){2: lose("dev-cakey-tunnel")}, nil},
		{"an old copy of etcd's in the middle", nil, map[int]func(world, map[string]*corev1.Secret){3: putBackOld("dev-cakey-etcd")}, nil},
		{"an old copy of the front proxy's in the middle", nil, map[int]func(world, map[string]*corev1.Secret){2: putBackOld("dev-cakey-front-proxy")}, nil},
		{"an old copy of the tunnel's in the middle", nil, map[int]func(world, map[string]*corev1.Secret){2: putBackOld("dev-cakey-tunnel")}, nil},
		{"etcd's certificates are due in the middle", nil, map[int]func(world, map[string]*corev1.Secret){2: due}, nil},
		{"etcd's key is lost, and its certificates are due in the middle", lose("dev-cakey-etcd"), map[int]func(world, map[string]*corev1.Secret){2: due}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, fmt.Sprintf("internal-lost-%d", i), 3)
			before := secretsOf(t, w.cp)
			if c.first != nil {
				c.first(w, before)
				pass(t, w.r, w.clock, w.cp)
				expectCertificatesReady(t, w.cp, metav1.ConditionFalse, lodiav1alpha1.ReasonCAMissing)
			}
			at := map[int]func(){}
			for p, do := range c.at {
				at[p] = func() { do(w, before) }
			}
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs, replacing)
			w.completes(o, at)
			w.ends(o, before)
			w.expectRefused(c.refused...)
		})
	}
}

func TestAnOldCopyOfAnInternalCACountsAsLostAfterTheEnd(t *testing.T) {
	for i, c := range internalPairs {
		t.Run(c.ca, func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, fmt.Sprintf("internal-old-copy-%d", i), 1)
			before := secretsOf(t, w.cp)
			first := newRotation(t, w.cp, "first", 0, ofInternalCAs)
			w.completes(first, nil)
			deleteSecrets(t, w.cp, "dev-cakey-"+c.ca)
			putBack(t, w.cp, before["dev-cakey-"+c.ca])
			versions, _ := resourceVersions(t, w.cp)
			pass(t, w.r, w.clock, w.cp)
			expectCAMissing(t, w.cp, "missing or unreadable CA key: "+c.ca+"; nothing it signs is written"+replaceInternalCAs("dev-cakey-"+c.ca))
			if after, _ := resourceVersions(t, w.cp); !maps.Equal(after, versions) {
				t.Error("beside an old copy of the CA the run wrote a Secret")
			}
			again := newRotation(t, w.cp, "again", 0, ofInternalCAs, replacing)
			w.completes(again, nil)
			w.ends(again, before)
			w.expectRefused()
		})
	}
}

func TestAnObjectOfTheInternalCAsSaysWhatHoldsItsEndUp(t *testing.T) {
	const (
		long    = "; if that takes long, the conditions of ControlPlane dev say why"
		restart = "etcd's members and the API servers restart until they use the new etcd CA alone" + long
		end     = "the rotation ends once every API server has restarted and nothing in the tenant trusts an old CA any more" + long
	)
	for i, c := range []struct {
		lost, held, want string
		still            []string
	}{
		{"", membersHeld, restart, []string{"dev-etcd-ca"}},
		{"", apiServersHeld, end, nil},
		{"", nodesHeld, "the old tunnel CA leaves dev-tunnel-ca once the nodes have a certificate of the new one" + long, []string{"dev-tunnel-ca"}},
		{"", copyHeld, end, nil},
		{"dev-cakey-etcd", apiServersHeld, restart, []string{"dev-etcd-ca"}},
		{"dev-cakey-front-proxy", copyHeld, "the old front-proxy CA leaves dev-front-proxy-ca once the ConfigMap extension-apiserver-authentication in the tenant has the new one" + long, []string{"dev-front-proxy-ca"}},
	} {
		t.Run(strings.TrimSpace(c.lost+" "+c.held), func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, fmt.Sprintf("internal-held-%d", i), 3)
			before := secretsOf(t, w.cp)
			if c.lost != "" {
				deleteSecrets(t, w.cp, c.lost)
			}
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs, replacing)
			w.held = c.held
			for p := range 8 {
				w.pass(p)
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != c.want {
				t.Errorf("while %s the object says %q, want %q", c.held, message, c.want)
			}
			var still []string
			for _, ca := range internalPairs {
				if len(certificatesIn(t, w.cp, ca.bundle, lodiav1alpha1.CACertKey)) > 1 {
					still = append(still, ca.bundle)
				}
			}
			if !slices.Equal(still, c.still) {
				t.Errorf("while %s an old CA stands beside the new one in %v, want %v", c.held, still, c.still)
			}
			w.held = ""
			w.completes(o, nil)
			w.ends(o, before)
			w.expectRefused()
			want := "nothing trusts the old internal CAs but an extension API server with a CA file of its own; what any extension API server has open from before lasts until it restarts, see https://docs.lodia.io/guides/rotate-internal-cas/"
			if message := readyMessage(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted); message != want {
				t.Errorf("Completed says %q, want %q", message, want)
			}
		})
	}
}

func TestEtcdsOldCAStaysForFiveMinutesAfterTheAPIServersPairIsOfTheNewOne(t *testing.T) {
	w := newInternalWorld(t, "internal-settles", 1)
	newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	pass(t, w.r, w.clock, w.cp)
	w.follow()
	pass(t, w.r, w.clock, w.cp)
	pair, own := secretOf(t, w.cp, "dev-apiserver-etcd-client"), parseTLS(t, secretOf(t, w.cp, "dev-cakey-etcd")).Cert
	if !bytes.Equal(parseTLS(t, pair).Cert.RawIssuer, own.RawSubject) {
		t.Fatal("dev-apiserver-etcd-client is not of the new CA yet")
	}
	for _, at := range []struct {
		after time.Duration
		want  int
	}{{propagation - time.Second, 2}, {propagation + time.Second, 1}} {
		w.clock.SetTime(appliedAt(t, pair).Add(at.after))
		reconcileOnce(t, w.r, w.cp)
		if bundle := certificatesIn(t, w.cp, "dev-etcd-ca", lodiav1alpha1.CACertKey); len(bundle) != at.want {
			t.Errorf("%s after dev-apiserver-etcd-client was written dev-etcd-ca holds %v, want %d CAs", at.after, subjects(bundle), at.want)
		}
	}
}

func TestEtcdsOldCAStaysUntilTheGenerationWithoutItMayCome(t *testing.T) {
	w := newInternalWorld(t, "internal-bucket-fails", 1)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	w.pass(0)
	stamp := restartTimesOf(t, w.cp)["dev-etcd-ca"]
	for p := 1; p < 7; p++ {
		etcdRuns(t, w.cp, contract.EtcdMembers{Generation: 2, Ready: p != 4, Stranded: true})
		w.pass(p)
		if bundle := certificatesIn(t, w.cp, "dev-etcd-ca", lodiav1alpha1.CACertKey); len(bundle) != 2 {
			t.Errorf("run %d while the member may not start again: dev-etcd-ca holds %v, want both CAs", p, subjects(bundle))
		}
		if at := restartTimesOf(t, w.cp)["dev-etcd-ca"]; at != stamp {
			t.Errorf("run %d restarts the API servers for %s, want none", p, at)
		}
	}
	expectGenerations(t, w.cp, 2)
	if want, message := "etcd's next certificates wait until a snapshot reaches the bucket, see BackupReady; the present ones end "+stampOf(parseTLS(t, secretOf(t, w.cp, "dev-etcd-server-2")).Cert.NotAfter), readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != want {
		t.Errorf("the object says %q, want %q", message, want)
	}
	w.pass(7)
	if bundle := certificatesIn(t, w.cp, "dev-etcd-ca", lodiav1alpha1.CACertKey); len(bundle) != 1 {
		t.Errorf("once the member starts again dev-etcd-ca holds %v, want the new CA alone", subjects(bundle))
	}
	if w.named != 3 {
		t.Errorf("once the member starts again the Etcd names generation %d, want 3", w.named)
	}
	w.completes(o, nil)
	w.expectRefused()
}

func TestEtcdsOldCAStaysAwayOnceItHasLeft(t *testing.T) {
	const restart = "etcd's members and the API servers restart until they use the new etcd CA alone; if that takes long, the conditions of ControlPlane dev say why"
	for i, c := range []struct {
		name  string
		first func(*internalWorld)
		then  func(*internalWorld)
	}{
		{"the generation without it is refused, and a member goes away", func(w *internalWorld) {
			w.r.Client = failingApply{Client: controller, secret: "dev-etcd-ca-3"}
		}, func(w *internalWorld) {
			for range 6 {
				reconcileFails(w.t, w.r, w.cp)
				w.clock.SetTime(w.clock.Now().Add(propagation + 2*time.Second))
				w.follow()
			}
			w.r.Client = controller
			etcdRuns(w.t, w.cp, contract.EtcdMembers{Generation: 2})
		}},
		{"the roots of the generation without it are lost", func(w *internalWorld) { w.held = membersHeld }, func(w *internalWorld) {
			deleteSecrets(w.t, w.cp, "dev-etcd-ca-3")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, fmt.Sprintf("internal-stays-away-%d", i), 3)
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
			bundle := func() []*x509.Certificate { return certificatesIn(t, w.cp, "dev-etcd-ca", lodiav1alpha1.CACertKey) }
			w.pass(1)
			c.first(w)
			for p := 2; len(bundle()) > 1; p++ {
				if p == 10 {
					t.Fatal("etcd's old CA does not leave dev-etcd-ca in 10 runs")
				}
				w.pass(p)
			}
			stamp := restartTimesOf(t, w.cp)["dev-etcd-ca"]
			c.then(w)
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != restart {
				t.Errorf("while the members trust the old CA the object says %q, want %q", message, restart)
			}
			w.pass(10)
			if left := bundle(); len(left) != 1 {
				t.Errorf("dev-etcd-ca holds %v again, want the new CA alone", subjects(left))
			}
			w.held = ""
			w.follow()
			w.completes(o, nil)
			if at := restartTimesOf(t, w.cp)["dev-etcd-ca"]; at != stamp {
				t.Errorf("the API servers restart for %s once more, want %s", at, stamp)
			}
			w.expectRefused()
		})
	}
}

func TestTheAPIServersKeepTheirPairWhileTheMembersKnowNothingOfTheNewCA(t *testing.T) {
	for i, c := range []struct {
		name  string
		first func(t *testing.T, cp *lodiav1alpha1.ControlPlane, r *pki.Part, clock *clocktesting.FakePassiveClock)
		lost  []string
		next  string
	}{
		{"the generation that names it lacks a certificate", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, r *pki.Part, clock *clocktesting.FakePassiveClock) {
			rotatedRecord(t, cp, "etcd", false, clock.Now())
			reconcileOnce(t, r, cp)
			expectGenerations(t, cp, 1, 2)
		}, []string{"dev-etcd-client-2"}, "dev-etcd-client-3"},
		{"the members' generation lacks a certificate, and the key and the bundle are lost", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *pki.Part, _ *clocktesting.FakePassiveClock) {
			newRotation(t, cp, "rotate", 0, ofInternalCAs, replacing)
		}, []string{"dev-cakey-etcd", "dev-etcd-ca", "dev-etcd-client-1"}, "dev-etcd-client-2"},
		{"the key and every generation are lost", func(t *testing.T, cp *lodiav1alpha1.ControlPlane, _ *pki.Part, _ *clocktesting.FakePassiveClock) {
			newRotation(t, cp, "rotate", 0, ofInternalCAs, replacing)
		}, []string{"dev-cakey-etcd", "dev-etcd-ca-1", "dev-etcd-server-1", "dev-etcd-client-1", "dev-etcd-peer-1", "dev-etcd-backup-restore-1"}, "dev-etcd-client-2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, clock := etcdTenant(t, fmt.Sprintf("etcd-pair-stays-%d", i))
			before := parseTLS(t, secretOf(t, cp, "dev-apiserver-etcd-client")).Cert
			c.first(t, cp, r, clock)
			deleteSecrets(t, cp, c.lost...)
			reconcileOnce(t, r, cp)
			if secretsOf(t, cp)[c.next] == nil {
				t.Fatal("no generation came in place of the one that lacks a certificate")
			}
			if pair := parseTLS(t, secretOf(t, cp, "dev-apiserver-etcd-client")).Cert; !pair.Equal(before) {
				t.Errorf("%s has signed the API servers' certificate, and every member runs the first generation", pair.Issuer.CommonName)
			}
			if bundle := certificatesIn(t, cp, "dev-etcd-ca", lodiav1alpha1.CACertKey); len(bundle) != 2 {
				t.Errorf("dev-etcd-ca holds %d CAs, want the old one beside the new", len(bundle))
			}
			expectCertificatesReady(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		})
	}
}

func TestARotationThatStoppedHalfwayIsOfAllThreeCAsAlsoOnceItsObjectIsGone(t *testing.T) {
	w := newInternalWorld(t, "internal-left", 3)
	before := secretsOf(t, w.cp)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	w.r.Client = failingApply{Client: controller, secret: "dev-cakey-tunnel"}
	w.pass(1)
	if secretsOf(t, w.cp)["dev-cakey-etcd"].ResourceVersion == before["dev-cakey-etcd"].ResourceVersion {
		t.Fatal("the run did not begin with etcd's CA")
	}
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	w.r.Client = controller
	for p := range 12 {
		w.pass(p + 2)
	}
	w.ends(o, before)
	w.expectRefused()
}

func TestTheRotationIsNotOverWhileAMemberTrustsEtcdsOldCA(t *testing.T) {
	w := newInternalWorld(t, "internal-slow-members", 3)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	for p := range 12 {
		if w.members[0].generation == 2 {
			w.held = membersHeld
		}
		w.pass(p)
	}
	if w.named != 3 || w.members[0].generation != 2 {
		t.Fatalf("the Etcd names generation %d and the members run %d, want 3 and 2", w.named, w.members[0].generation)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	w.held = ""
	w.completes(o, nil)
	w.expectRefused()
}

func TestTheOldTunnelCASaysWhenItLeaves(t *testing.T) {
	w := newInternalWorld(t, "internal-leaves", 1)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	w.pass(1)
	w.pass(2)
	w.clock.SetTime(w.since.Add(time.Minute))
	reconcileOnce(t, w.r, w.cp)
	if want, message := "the old tunnel CA leaves dev-tunnel-ca at "+stampOf(w.since.Add(propagation+time.Second)), readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); message != want {
		t.Errorf("a minute after the nodes have their certificate the object says %q, want %q", message, want)
	}
}

func uidsOnInternal(w *internalWorld) map[string][]types.UID {
	w.t.Helper()
	out := map[string][]types.UID{}
	for name, s := range secretsOf(w.t, w.cp) {
		if slices.Contains([]string{"dev-cakey-etcd", "dev-cakey-front-proxy", "dev-cakey-tunnel"}, name) {
			out[name] = uidsOn(s)
		}
	}
	return out
}

func (w *internalWorld) expectNamed(when string, want ...types.UID) {
	w.t.Helper()
	for name, uids := range uidsOnInternal(w) {
		if !slices.Equal(uids, want) {
			w.t.Errorf("%s %s names %v, want %v", when, name, uids, want)
		}
	}
}

func TestTheNextObjectOfTheInternalCAsWaitsForTheEndOfAllThree(t *testing.T) {
	const then = "; the rotation for this object starts by itself after that"
	w := newInternalWorld(t, "internal-queue", 1)
	first := newRotation(t, w.cp, "first", 0, ofInternalCAs)
	w.held = nodesHeld
	w.pass(1)
	second := newRotation(t, w.cp, "second", 0, ofInternalCAs)
	for p := 2; p < 9; p++ {
		w.pass(p)
	}
	if ca := secretOf(t, w.cp, "dev-cakey-front-proxy"); ca.Data["replaced.crt"] != nil {
		t.Fatal("the front proxy's CA is still being replaced")
	}
	w.expectNamed("while the tunnel's old CA is trusted", first.UID)
	expectWaits := func(want string) {
		t.Helper()
		if message := readyMessage(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); message != want {
			t.Errorf("the object that waits says %q, want %q", message, want)
		}
	}
	expectWaits("CredentialRotation first is rotating the internal CAs" + then)
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	w.pass(9)
	expectWaits("a rotation of the internal CAs is under way, which no CredentialRotation asks for" + then)
	w.held = ""
	before := secretsOf(t, w.cp)
	w.completes(second, nil)
	w.ends(second, before)
	w.expectRefused()
}

func TestAnInternalCALostWhileTheObjectUnderWayIsGoneWaitsForAnObjectThatSaysReplace(t *testing.T) {
	w := newInternalWorld(t, "internal-waits-lost", 1)
	first := newRotation(t, w.cp, "first", 0, ofInternalCAs)
	w.pass(1)
	second := newRotation(t, w.cp, "second", 0, ofInternalCAs)
	w.pass(2)
	expectRotation(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	deleteSecrets(t, w.cp, "dev-cakey-tunnel")
	for p := 3; p < 10; p++ {
		w.pass(p)
	}
	want := "Secret dev-cakey-tunnel is lost: put its newest copy back, or set ifLost to Replace" + interrupts + seeRunbook
	if message := readyMessage(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != want {
		t.Errorf("the object that waits says %q, want %q", message, want)
	}
	w.expectNamed("beside the lost CA", first.UID)
	third := newRotation(t, w.cp, "third", 0, ofInternalCAs, replacing)
	w.completes(third, nil)
	w.expectNamed("after the object that says Replace", second.UID, third.UID)
	expectRotation(t, second, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	w.expectRefused()
}

func TestAnObjectWhoseThreeRecordsAreLostRotatesNothingMore(t *testing.T) {
	w := newInternalWorld(t, "internal-records-lost", 1)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs, replacing)
	w.pass(1)
	deleteSecrets(t, w.cp, "dev-cakey-etcd", "dev-cakey-front-proxy", "dev-cakey-tunnel")
	w.pass(2)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	expectCAMissing(t, w.cp, "missing or unreadable CA key: etcd, tunnel, front-proxy; nothing it signs is written"+replaceInternalCAs("dev-cakey-etcd", "dev-cakey-tunnel", "dev-cakey-front-proxy"))
	if uids := uidsOnInternal(w); len(uids) != 0 {
		t.Errorf("the lost CAs were made anew: %v", uids)
	}
}

func TestAnObjectOfTheInternalCAsWaitsForItsFirstWrite(t *testing.T) {
	w := newInternalWorld(t, "internal-first-write", 1)
	o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
	w.r.Client = failingApply{Client: controller, secret: "dev-cakey-etcd"}
	reconcileFails(t, w.r, w.cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "CertificatesReady of ControlPlane dev says what is missing" {
		t.Errorf("after a first write that failed the object says %q", message)
	}
	w.expectNamed("after a first write that failed")
}

func TestTheInternalCAsAreReplacedWhereNoEtcdRuns(t *testing.T) {
	for _, c := range []struct {
		name    string
		members int
		first   bool
	}{{"before-the-first", 1, true}, {"deleted-by-its-owner", 0, false}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newInternalWorld(t, "internal-"+c.name, c.members)
			before := secretsOf(t, w.cp)
			o := newRotation(t, w.cp, "rotate", 0, ofInternalCAs)
			if c.first {
				attemptSeeing(t, w.r, w.cp, pki.Seen{Secrets: labelledSecrets(t, w.cp), NoEtcdYet: true})
				for _, ca := range internalPairs {
					if bundle := certificatesIn(t, w.cp, ca.bundle, lodiav1alpha1.CACertKey); len(bundle) != 1 || bundle[0].Equal(certificatesOf(t, before[ca.bundle])[0]) {
						t.Errorf("before the first Etcd %s holds %v, want a new CA alone", ca.bundle, subjects(bundle))
					}
				}
				w.follow()
				w.refused = map[string]bool{}
			}
			w.completes(o, nil)
			w.expectNamed("at the end", o.UID)
			if !c.first {
				w.expectRefused()
			}
			for _, ca := range internalPairs {
				if bundle := certificatesIn(t, w.cp, ca.bundle, lodiav1alpha1.CACertKey); len(bundle) != 1 || bundle[0].Equal(certificatesOf(t, before[ca.bundle])[0]) {
					t.Errorf("%s holds %v at the end, want a new CA alone", ca.bundle, subjects(bundle))
				}
			}
		})
	}
}

func certificatesOf(t *testing.T, bundle *corev1.Secret) []*x509.Certificate {
	t.Helper()
	list, err := certs.ParseCerts(bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	return list
}
