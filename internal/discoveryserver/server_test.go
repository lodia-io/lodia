// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package discoveryserver

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/testenv"
)

const baseURL = "https://oidc.lodia.test/tenants"

var (
	k8s   client.Client
	admin *rest.Config
	keys  = mustKeys()
)

func TestMain(m *testing.M) {
	if !testenv.Available() {
		os.Exit(m.Run())
	}
	env := testenv.Start(testenv.Options{})
	k8s, admin = env.Client, env.Admin()
	os.Exit(env.Finish(m.Run()))
}

func needsEnvtest(t *testing.T) {
	t.Helper()
	if k8s == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
}

func mustKeys() map[string][]byte {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		panic(err)
	}
	return map[string][]byte{"signing.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})}
}

func rendered(t *testing.T, issuer string, entries map[string][]byte) map[string]string {
	t.Helper()
	set, err := sakeys.Load(entries)
	if err != nil {
		t.Fatal(err)
	}
	data, err := discovery.Render(issuer, set)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type fixture struct {
	namespace, policy string
}

func published(t *testing.T) *fixture {
	t.Helper()
	needsEnvtest(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "discovery-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	f := &fixture{namespace: ns.Name, policy: discovery.PolicyName(ns.Name)}
	f.createPolicy(t)
	f.createBinding(t)
	t.Cleanup(func() {
		ctx := context.Background()
		_ = k8s.Delete(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{ObjectMeta: metav1.ObjectMeta{Name: f.policy}})
		_ = k8s.Delete(ctx, &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: f.policy}})
		_ = k8s.Delete(ctx, ns)
	})
	return f
}

func (f *fixture) createPolicy(t *testing.T) {
	t.Helper()
	fail := admissionregistrationv1.Fail
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: f.policy},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: &fail,
			MatchConstraints: &admissionregistrationv1.MatchResources{
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": f.namespace}},
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
				}}},
			},
			Validations: []admissionregistrationv1.Validation{{Expression: "true"}},
		},
	}
	if err := k8s.Create(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) createBinding(t *testing.T) {
	t.Helper()
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: f.policy},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        f.policy,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	if err := k8s.Create(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) objects(t *testing.T) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
	t.Helper()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: f.policy}, policy); err != nil {
		t.Fatal(err)
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: f.policy}, binding); err != nil {
		t.Fatal(err)
	}
	return policy, binding
}

func (f *fixture) waitForTheGrace(t *testing.T) {
	t.Helper()
	time.Sleep(time.Until(discovery.EnforcedFrom(f.objects(t)).Add(time.Second)))
}

func (f *fixture) document(t *testing.T, uid string, change ...func(*corev1.ConfigMap)) *corev1.ConfigMap {
	t.Helper()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      uid,
			Namespace: f.namespace,
			Labels: map[string]string{
				discovery.ControlPlaneLabel:          "tenant",
				discovery.ControlPlaneUIDLabel:       uid,
				discovery.ControlPlaneNamespaceLabel: "team-a",
			},
		},
		Data: rendered(t, discovery.Issuer(baseURL, uid), keys),
	}
	for _, c := range change {
		c(cm)
	}
	if err := k8s.Create(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	return cm
}

func newUID() string { return string(uuid.NewUUID()) }

type running struct {
	server         *Server
	public, probes string
	cancel         context.CancelFunc
	done           chan error
}

func newServer(t *testing.T, cfg *rest.Config, f *fixture) *Server {
	t.Helper()
	s, err := New(cfg, Options{URL: baseURL, Namespace: f.namespace, Policy: f.policy, Log: slog.New(slog.NewTextHandler(t.Output(), nil))})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func serve(t *testing.T, s *Server) *running {
	t.Helper()
	public, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	probes, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{server: s, public: "http://" + public.Addr().String(), probes: "http://" + probes.Addr().String(), cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- s.Serve(ctx, public, probes) }()
	t.Cleanup(func() {
		cancel()
		if err := <-r.done; err != nil {
			t.Error(err)
		}
	})
	return r
}

func start(t *testing.T, f *fixture) *running {
	t.Helper()
	return serve(t, newServer(t, admin, f))
}

type answer struct {
	status int
	header http.Header
	body   string
}

var plain = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}

func request(t *testing.T, method, address string, header map[string]string) answer {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := plain.Do(req)
	if err != nil {
		return answer{}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return answer{status: resp.StatusCode, header: resp.Header, body: string(body)}
}

func (r *running) get(t *testing.T, uid, path string) answer {
	t.Helper()
	return request(t, http.MethodGet, r.public+"/tenants/"+uid+path, nil)
}

func (r *running) ready(t *testing.T) bool {
	t.Helper()
	return request(t, http.MethodGet, r.probes+"/readyz", nil).status == http.StatusOK
}

func (r *running) live(t *testing.T) bool {
	t.Helper()
	return request(t, http.MethodGet, r.probes+"/healthz", nil).status == http.StatusOK
}

func (r *running) serves(t *testing.T, cm *corev1.ConfigMap) error {
	t.Helper()
	got := r.get(t, cm.Name, discovery.JWKSPath)
	if got.status != http.StatusOK || got.body != cm.Data[discovery.JWKSKey] {
		return fmt.Errorf("the key set of %s answers %d %q", cm.Name, got.status, got.body)
	}
	return nil
}

func (r *running) servesNot(t *testing.T, uid string) error {
	t.Helper()
	for _, path := range []string{discovery.ConfigurationPath, discovery.JWKSPath} {
		if got := r.get(t, uid, path); got.status != http.StatusNotFound || got.header.Get("Cache-Control") != "no-store" {
			return fmt.Errorf("%s%s answers %d with Cache-Control %q", uid, path, got.status, got.header.Get("Cache-Control"))
		}
	}
	return nil
}

func (r *running) becomesReady(t *testing.T) {
	t.Helper()
	testenv.Eventually(t, func() error {
		if !r.ready(t) {
			return errors.New("not ready")
		}
		return nil
	})
}

func TestItServesBothDocumentsAsKubeAPIServerDoes(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	r := start(t, f)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	for path, want := range map[string]struct{ contentType, body string }{
		discovery.ConfigurationPath: {"application/json", cm.Data[discovery.ConfigurationKey]},
		discovery.JWKSPath:          {"application/jwk-set+json", cm.Data[discovery.JWKSKey]},
	} {
		for _, header := range []map[string]string{
			nil,
			{"Host": "evil.example"},
			{"Host": "evil.example", "X-Forwarded-Host": "evil.example", "X-Forwarded-Proto": "http", "X-Forwarded-Prefix": "/other"},
		} {
			address := r.public + "/tenants/" + cm.Name + path
			got := request(t, http.MethodGet, address, header)
			if got.status != http.StatusOK || got.body != want.body {
				t.Fatalf("GET %s with %v: %d %q", path, header, got.status, got.body)
			}
			if got.header.Get("Content-Type") != want.contentType || got.header.Get("Cache-Control") != "public, max-age=3600" {
				t.Fatalf("GET %s: Content-Type %q, Cache-Control %q", path, got.header.Get("Content-Type"), got.header.Get("Cache-Control"))
			}
			head := request(t, http.MethodHead, address, header)
			if head.status != http.StatusOK || head.body != "" || head.header.Get("Content-Length") != fmt.Sprint(len(want.body)) {
				t.Fatalf("HEAD %s: %d, %q, Content-Length %q", path, head.status, head.body, head.header.Get("Content-Length"))
			}
			if head.header.Get("Content-Type") != want.contentType || head.header.Get("Cache-Control") != "public, max-age=3600" {
				t.Fatalf("HEAD %s: Content-Type %q, Cache-Control %q", path, head.header.Get("Content-Type"), head.header.Get("Cache-Control"))
			}
		}
	}
	if !r.live(t) {
		t.Fatal("not live")
	}
}

func TestAnythingElseIsNotFoundAndNeverStored(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	r := start(t, f)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	uid := cm.Name
	for _, c := range []struct{ method, path string }{
		{http.MethodGet, "/tenants/" + newUID() + discovery.JWKSPath},
		{http.MethodGet, "/tenants/" + strings.ToUpper(uid) + discovery.JWKSPath},
		{http.MethodGet, "/tenants/" + uid[1:] + discovery.JWKSPath},
		{http.MethodGet, "/tenants/" + uid + "0" + discovery.JWKSPath},
		{http.MethodGet, "/tenants/" + strings.ReplaceAll(uid, "-", "_") + discovery.JWKSPath},
		{http.MethodGet, "/" + uid + discovery.JWKSPath},
		{http.MethodGet, "/other/" + uid + discovery.JWKSPath},
		{http.MethodGet, "/tenants/x/" + uid + discovery.JWKSPath},
		{http.MethodGet, "/tenants/" + uid + discovery.JWKSPath + "/"},
		{http.MethodGet, "/tenants/" + uid + "/openid/v1/jwks.json"},
		{http.MethodGet, "/tenants/" + uid + "/.well-known/openid-configuration/"},
		{http.MethodGet, "/tenants/" + uid},
		{http.MethodGet, "/tenants/" + uid + "/"},
		{http.MethodGet, "/tenants/"},
		{http.MethodGet, "/"},
		{http.MethodGet, "/readyz"},
		{http.MethodPost, "/tenants/" + uid + discovery.JWKSPath},
		{http.MethodPut, "/tenants/" + uid + discovery.ConfigurationPath},
		{http.MethodDelete, "/tenants/" + uid + discovery.JWKSPath},
		{http.MethodOptions, "/tenants/" + uid + discovery.JWKSPath},
	} {
		got := request(t, c.method, r.public+c.path, nil)
		if got.status != http.StatusNotFound || got.header.Get("Cache-Control") != "no-store" {
			t.Errorf("%s %s: %d with Cache-Control %q", c.method, c.path, got.status, got.header.Get("Cache-Control"))
		}
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, r.public+"/tenants/"+uid+discovery.JWKSPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Large", strings.Repeat("x", 16<<10))
	resp, err := plain.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("16 KiB of headers: %d", resp.StatusCode)
	}
}

func TestItServesNothingWhileThePolicyIsNotInPlace(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	r := start(t, f)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	stopped := func(what string) {
		t.Helper()
		testenv.Eventually(t, func() error {
			if r.ready(t) {
				return errors.New("ready " + what)
			}
			return r.servesNot(t, cm.Name)
		})
		if !r.live(t) {
			t.Fatalf("not live %s", what)
		}
	}
	served := func(what string) {
		t.Helper()
		testenv.Eventually(t, func() error {
			if !r.ready(t) {
				return errors.New("not ready " + what)
			}
			return r.serves(t, cm)
		})
	}
	update := func(change func(*admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec)) {
		t.Helper()
		_, binding := f.objects(t)
		change(&binding.Spec)
		if err := k8s.Update(t.Context(), binding); err != nil {
			t.Fatal(err)
		}
	}

	update(func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
		s.MatchResources = &admissionregistrationv1.MatchResources{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"x": "y"}}}
	})
	stopped("with a binding narrowed by matchResources")
	update(func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) { s.MatchResources = nil })
	served("once the binding is unnarrowed")

	update(func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
		s.ValidationActions = []admissionregistrationv1.ValidationAction{admissionregistrationv1.Warn, admissionregistrationv1.Audit}
	})
	stopped("with a binding that does not Deny")
	update(func(s *admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec) {
		s.ValidationActions = []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}
	})
	served("once the binding denies")

	_, binding := f.objects(t)
	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	stopped("without the binding")
	f.createBinding(t)
	older := func(what string) {
		t.Helper()
		testenv.Eventually(t, func() error {
			if !r.ready(t) {
				return errors.New("not ready " + what)
			}
			return r.servesNot(t, cm.Name)
		})
	}
	older("with a binding made again, for a document older than its grace")

	policy, _ := f.objects(t)
	if err := k8s.Delete(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
	stopped("without the policy")
	f.createPolicy(t)
	f.waitForTheGrace(t)
	older("with a policy made again, for a document older than its grace")

	if err := k8s.Delete(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	again := f.document(t, cm.Name)
	testenv.Eventually(t, func() error {
		if !r.ready(t) {
			return errors.New("not ready")
		}
		return r.serves(t, again)
	})
}

func TestADocumentCreatedWithinTheGraceIsNeverServed(t *testing.T) {
	t.Parallel()
	f := published(t)
	early := f.document(t, newUID())
	r := start(t, f)
	f.waitForTheGrace(t)
	late := f.document(t, newUID())
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, late) })
	if err := r.servesNot(t, early.Name); err != nil {
		t.Fatal(err)
	}
	early.Labels["changed"] = "after-the-grace"
	if err := k8s.Update(t.Context(), early); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if err := r.servesNot(t, early.Name); err != nil {
		t.Fatalf("after an update past the grace: %v", err)
	}
}

func TestADocumentBeingDeletedIsNotServed(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	held := f.document(t, newUID(), func(cm *corev1.ConfigMap) { cm.Finalizers = []string{"lodia.io/test-hold"} })
	t.Cleanup(func() {
		held.Finalizers = nil
		if err := k8s.Update(context.Background(), held); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
	})
	r := start(t, f)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, held) })
	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(held), held); err != nil || held.DeletionTimestamp == nil {
		t.Fatalf("the document is not held terminating: %v", err)
	}
	testenv.Eventually(t, func() error { return r.servesNot(t, held.Name) })
}

func TestADocumentWhoseNameLabelsAndIssuerDisagreeIsNotServed(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	other := newUID()
	var refused []string
	for _, change := range []func(*corev1.ConfigMap){
		func(cm *corev1.ConfigMap) { cm.Labels[discovery.ControlPlaneUIDLabel] = other },
		func(cm *corev1.ConfigMap) { delete(cm.Labels, discovery.ControlPlaneUIDLabel) },
		func(cm *corev1.ConfigMap) { delete(cm.Labels, discovery.ControlPlaneNamespaceLabel) },
		func(cm *corev1.ConfigMap) { cm.Labels[discovery.ControlPlaneNamespaceLabel] = "" },
		func(cm *corev1.ConfigMap) { cm.Data = rendered(t, discovery.Issuer(baseURL, other), keys) },
		func(cm *corev1.ConfigMap) {
			cm.Data = rendered(t, discovery.Issuer("https://other.lodia.test", cm.Name), keys)
		},
		func(cm *corev1.ConfigMap) {
			cm.Data[discovery.ConfigurationKey] = rendered(t, discovery.Issuer(baseURL, other), keys)[discovery.ConfigurationKey]
		},
	} {
		refused = append(refused, f.document(t, newUID(), change).Name)
	}
	refused = append(refused, f.document(t, "zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz").Name)
	control := f.document(t, newUID())
	r := start(t, f)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, control) })
	for _, uid := range refused {
		if err := r.servesNot(t, uid); err != nil {
			t.Error(err)
		}
	}
}

func TestItIsLiveWithoutAManagementAPIButNotReady(t *testing.T) {
	needsEnvtest(t)
	unreachable := rest.CopyConfig(admin)
	unreachable.Host = "https://127.0.0.1:1"
	r := serve(t, newServer(t, unreachable, &fixture{namespace: "discovery", policy: discovery.PolicyName("discovery")}))
	testenv.Eventually(t, func() error {
		if !r.live(t) {
			return errors.New("not live")
		}
		return nil
	})
	for range 10 {
		if r.ready(t) || !r.live(t) {
			t.Fatalf("ready %t, live %t without a management API", r.ready(t), r.live(t))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type proxy struct {
	t      *testing.T
	target string
	addr   string
	mu     sync.Mutex
	l      net.Listener
	conns  []net.Conn
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	p := &proxy{t: t, target: target}
	p.listen("127.0.0.1:0")
	t.Cleanup(p.cut)
	return p
}

func (p *proxy) listen(addr string) {
	p.t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		p.t.Fatal(err)
	}
	p.mu.Lock()
	p.l, p.addr = l, l.Addr().String()
	p.mu.Unlock()
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
		}
	}()
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.l != nil {
		_ = p.l.Close()
		p.l = nil
	}
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

func TestItStaysReadyAndServesThroughALostManagementAPI(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	target, err := url.Parse(admin.Host)
	if err != nil {
		t.Fatal(err)
	}
	p := newProxy(t, target.Host)
	through := rest.CopyConfig(admin)
	through.Host = "https://" + p.addr
	r := serve(t, newServer(t, through, f))
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	p.cut()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !r.ready(t) {
			t.Fatal("not ready without the management API")
		}
		if err := r.serves(t, cm); err != nil {
			t.Fatalf("without the management API: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	p.listen(p.addr)
	update := cm.DeepCopy()
	update.Data = rendered(t, discovery.Issuer(baseURL, cm.Name), map[string][]byte{"signing.key": keys["signing.key"], "verify-b.pub": publicPEM(t)})
	if err := k8s.Update(t.Context(), update); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error { return r.serves(t, update) })
}

func publicPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

func TestAtSIGTERMReadinessFailsFirstAndItStopsAfterTheDelay(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	s := newServer(t, admin, f)
	s.ShutdownDelay = 2 * time.Second
	public, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	probes, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx, public, probes) }()
	r := &running{server: s, public: "http://" + public.Addr().String(), probes: "http://" + probes.Addr().String()}
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	stopping := time.Now()
	cancel()
	testenv.EventuallyWithin(t, time.Second, func() error {
		if r.ready(t) {
			return errors.New("still ready")
		}
		return nil
	})
	if err := r.serves(t, cm); err != nil {
		t.Fatalf("during the delay: %v", err)
	}
	if !r.live(t) {
		t.Fatal("not live during the delay")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("still serving 10s after SIGTERM")
	}
	if took := time.Since(stopping); took < 2*time.Second {
		t.Fatalf("stopped %s after SIGTERM, before the delay", took)
	}
	if _, err := net.DialTimeout("tcp", public.Addr().String(), time.Second); err == nil {
		t.Fatal("the documents' port still accepts")
	}
}

func TestANewVersionIsServedOnlyAfterALiveReadOfThePolicy(t *testing.T) {
	for name, live := range map[string]func(*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding){
		"its binding gone": func(policy *admissionregistrationv1.ValidatingAdmissionPolicy, _ *admissionregistrationv1.ValidatingAdmissionPolicyBinding) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
			return policy, nil
		},
		"the policy made again": func(policy *admissionregistrationv1.ValidatingAdmissionPolicy, binding *admissionregistrationv1.ValidatingAdmissionPolicyBinding) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
			again := policy.DeepCopy()
			again.CreationTimestamp = metav1.Now()
			return again, binding
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := published(t)
			f.waitForTheGrace(t)
			cm := f.document(t, newUID())
			s := newServer(t, admin, f)
			read := s.live
			var changed sync.Mutex
			lagging := false
			s.live = func(ctx context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error) {
				policy, binding, err := read(ctx)
				changed.Lock()
				defer changed.Unlock()
				if lagging && err == nil {
					policy, binding = live(policy, binding)
				}
				return policy, binding, err
			}
			r := serve(t, s)
			r.becomesReady(t)
			testenv.Eventually(t, func() error { return r.serves(t, cm) })

			changed.Lock()
			lagging = true
			changed.Unlock()
			planted := cm.DeepCopy()
			planted.Data = rendered(t, discovery.Issuer(baseURL, cm.Name), map[string][]byte{"signing.key": keys["signing.key"], "verify-planted.pub": publicPEM(t)})
			if err := k8s.Update(t.Context(), planted); err != nil {
				t.Fatal(err)
			}
			testenv.Eventually(t, func() error {
				if got := r.get(t, cm.Name, discovery.JWKSPath); got.body == planted.Data[discovery.JWKSKey] {
					t.Fatal("a version is served that the live read of the policy refuses")
				}
				return r.servesNot(t, cm.Name)
			})
			if !r.ready(t) {
				t.Fatal("not ready while the watched policy is in place")
			}
		})
	}
}

func TestReadinessWaitsForTheHandlerToHoldTheInitialList(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	s := newServer(t, admin, f)
	read := s.live
	var calls sync.Mutex
	n := 0
	s.live = func(ctx context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error) {
		calls.Lock()
		n++
		first := n == 1
		calls.Unlock()
		if !first {
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}
		return read(ctx)
	}
	s.mu.Lock()
	r := serve(t, s)
	testenv.Eventually(t, func() error {
		if !s.documents.HasSynced() {
			return errors.New("the documents' informer has not synced")
		}
		return nil
	})
	time.Sleep(300 * time.Millisecond)
	s.mu.Unlock()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if r.ready(t) {
			if err := r.serves(t, cm); err != nil {
				t.Fatalf("ready before the initial list is served: %v", err)
			}
		}
	}
	if !r.ready(t) {
		t.Fatal("not ready")
	}
}

func TestADeletedDocumentIsNotServed(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	r := start(t, f)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })
	if err := k8s.Delete(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error { return r.servesNot(t, cm.Name) })
}

func TestATombstoneDropsItsDocument(t *testing.T) {
	s := &Server{docs: map[string]*document{"gone": {}, "kept": {}}}
	s.gone(cache.DeletedFinalStateUnknown{Key: "discovery/gone", Obj: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "discovery", Name: "gone"}}})
	if _, ok := s.docs["gone"]; ok {
		t.Error("the document of a tombstone is still held")
	}
	if _, ok := s.docs["kept"]; !ok {
		t.Error("another document is gone")
	}
}

func TestAVersionThatArrivesDuringALiveReadIsNotDecidedByIt(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	s := newServer(t, admin, f)
	read := s.live
	var mu sync.Mutex
	calls, spanning := 0, 0
	entered, next, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s.live = func(ctx context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error) {
		mu.Lock()
		calls++
		call, first := calls, spanning
		mu.Unlock()
		switch {
		case first == 0 || call < first:
			return read(ctx)
		case call == first:
			policy, binding, err := read(ctx)
			before := s.seq.Load()
			close(entered)
			for s.seq.Load() == before {
				select {
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				case <-time.After(10 * time.Millisecond):
				}
			}
			return policy, binding, err
		case call == first+1:
			close(next)
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-release:
			}
		}
		return read(ctx)
	}
	r := serve(t, s)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	mu.Lock()
	spanning = calls + 1
	mu.Unlock()
	other := f.document(t, newUID())
	<-entered
	arrived := cm.DeepCopy()
	arrived.Data = rendered(t, discovery.Issuer(baseURL, cm.Name), map[string][]byte{"signing.key": keys["signing.key"], "verify-arrived.pub": publicPEM(t)})
	if err := k8s.Update(t.Context(), arrived); err != nil {
		t.Fatal(err)
	}
	<-next
	if err := r.serves(t, other); err != nil {
		t.Fatalf("the version that arrived before the live read: %v", err)
	}
	if err := r.serves(t, cm); err != nil {
		t.Fatalf("a version that arrived during the live read is decided by it: %v", err)
	}
	close(release)
	testenv.Eventually(t, func() error { return r.serves(t, arrived) })
}

func TestAFailedLiveReadDecidesNothing(t *testing.T) {
	t.Parallel()
	f := published(t)
	f.waitForTheGrace(t)
	cm := f.document(t, newUID())
	s := newServer(t, admin, f)
	read := s.live
	var mu sync.Mutex
	failing, failures := false, 0
	s.live = func(ctx context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error) {
		mu.Lock()
		if failing {
			failures++
			mu.Unlock()
			return nil, nil, errors.New("the management API does not answer")
		}
		mu.Unlock()
		return read(ctx)
	}
	failed := func() int {
		mu.Lock()
		defer mu.Unlock()
		return failures
	}
	r := serve(t, s)
	r.becomesReady(t)
	testenv.Eventually(t, func() error { return r.serves(t, cm) })

	mu.Lock()
	failing = true
	mu.Unlock()
	arrived := cm.DeepCopy()
	arrived.Data = rendered(t, discovery.Issuer(baseURL, cm.Name), map[string][]byte{"signing.key": keys["signing.key"], "verify-arrived.pub": publicPEM(t)})
	if err := k8s.Update(t.Context(), arrived); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := r.serves(t, cm); err != nil {
			t.Fatalf("after %d failed live reads: %v", failed(), err)
		}
		if n := failed(); n < 2 {
			return fmt.Errorf("%d failed live reads since the version arrived, want the read tried again", n)
		}
		return nil
	})
	mu.Lock()
	failing = false
	mu.Unlock()
	testenv.Eventually(t, func() error { return r.serves(t, arrived) })
}

func shortened(t *testing.T) {
	t.Helper()
	kept := []time.Duration{readHeaderTimeout, readTimeout, writeTimeout, idleTimeout}
	readHeaderTimeout, readTimeout, writeTimeout, idleTimeout = 200*time.Millisecond, 3*time.Second, 3*time.Second, 300*time.Millisecond
	t.Cleanup(func() { readHeaderTimeout, readTimeout, writeTimeout, idleTimeout = kept[0], kept[1], kept[2], kept[3] })
}

func listening(t *testing.T) net.Conn {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := newHTTPServer(http.NotFoundHandler())
	go func() { _ = server.Serve(l) }()
	t.Cleanup(func() { _ = server.Close() })
	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func closedWithin(t *testing.T, conn net.Conn, r io.Reader, bound time.Duration) {
	t.Helper()
	started := time.Now()
	if err := conn.SetReadDeadline(started.Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := r.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("read %d bytes and %v, want the connection closed", n, err)
	}
	if took := time.Since(started); took >= bound {
		t.Fatalf("the connection closed after %s, want it within %s", took, bound)
	}
}

func TestAPartialRequestsConnectionIsClosedAtTheHeaderTimeout(t *testing.T) {
	shortened(t)
	conn := listening(t)
	if _, err := io.WriteString(conn, "GET /tenants HTTP/1.1\r\nHost: oidc.lodia.test\r\n"); err != nil {
		t.Fatal(err)
	}
	closedWithin(t, conn, conn, readTimeout/2)
}

func TestAnIdleConnectionIsClosedAtTheIdleTimeout(t *testing.T) {
	shortened(t)
	conn := listening(t)
	if _, err := io.WriteString(conn, "GET /tenants HTTP/1.1\r\nHost: oidc.lodia.test\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	in := bufio.NewReader(conn)
	resp, err := http.ReadResponse(in, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	closedWithin(t, conn, in, readTimeout/2)
}
