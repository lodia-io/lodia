// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && gateway

package e2e

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/discovery"
)

const (
	discoveryTenant           = "team-discovery"
	discoveryClass            = "e2e-discovery"
	discoveryNamespace        = "lodia-discovery"
	discoveryHost             = "oidc.lodia-discovery.test"
	discoveryURL              = "https://" + discoveryHost + "/lodia"
	discoveryGatewayNamespace = "lodia-e2e-discovery-gateway"
	discoveryGateway          = "discovery"
	discoveryPort             = 8443
	discoveryWriter           = "lodia-e2e-discovery-writer"
	workload                  = "workload"
	relyingAudience           = "sts." + discoveryHost
)

type calls struct {
	ok      int
	refused []string
	failed  []string
}

type tokenLoop struct {
	stop   context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	before calls
	fresh  calls
}

type closingTransport struct{ next http.RoundTripper }

func (c closingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Close = true
	return c.next.RoundTrip(req)
}

func newConnectionEachCall(cfg *rest.Config) (*kubernetes.Clientset, error) {
	cfg = rest.CopyConfig(cfg)
	cfg.NextProtos = []string{"http/1.1"}
	cfg.Timeout = 5 * time.Second
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return closingTransport{rt} })
	return kubernetes.NewForConfig(cfg)
}

func reviewWithAFreshToken(ctx context.Context, asking *kubernetes.Clientset, admin *rest.Config) error {
	requested, err := asking.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, workload, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: new(int64(600))}}, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("ask for a token: %w", err)
	}
	fresh, err := newConnectionEachCall(&rest.Config{Host: admin.Host, TLSClientConfig: rest.TLSClientConfig{CAData: admin.CAData}, BearerToken: requested.Status.Token})
	if err != nil {
		return fmt.Errorf("a client of the token: %w", err)
	}
	_, err = fresh.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	return err
}

func callWith(ctx context.Context, t *testing.T, admin *rest.Config, token string) *tokenLoop {
	t.Helper()
	signed, err := kubernetes.NewForConfig(&rest.Config{Host: admin.Host, TLSClientConfig: rest.TLSClientConfig{CAData: admin.CAData}, BearerToken: token, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	asking, err := newConnectionEachCall(admin)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(ctx)
	l := &tokenLoop{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(l.done)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case at := <-tick.C:
				_, err := signed.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
				l.record(ctx, &l.before, at, err)
				l.record(ctx, &l.fresh, at, reviewWithAFreshToken(ctx, asking, admin))
			}
		}
	}()
	return l
}

func (l *tokenLoop) record(ctx context.Context, c *calls, at time.Time, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case ctx.Err() != nil:
	case err == nil:
		c.ok++
	case apierrors.IsUnauthorized(err):
		c.refused = append(c.refused, at.UTC().Format(time.RFC3339Nano)+": "+err.Error())
	default:
		c.failed = append(c.failed, at.UTC().Format(time.RFC3339Nano)+": "+err.Error())
	}
}

func (l *tokenLoop) end() (calls, calls) {
	l.stop()
	<-l.done
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.before, l.fresh
}

func (c calls) check(t *testing.T, what string) {
	t.Helper()
	t.Logf("%s was accepted %d times, refused %d times, and %d calls got no answer through the two rollouts", what, c.ok, len(c.refused), len(c.failed))
	for _, f := range c.failed[:min(len(c.failed), 10)] {
		t.Logf("no answer: %s", f)
	}
	for _, r := range c.refused {
		t.Errorf("%s was refused: %s", what, r)
	}
	if c.ok == 0 {
		t.Errorf("%s was never accepted", what)
	}
}

func templateIssuers(template corev1.PodTemplateSpec) []string {
	var out []string
	for _, c := range template.Spec.Containers {
		if c.Name != "kube-apiserver" {
			continue
		}
		for _, arg := range c.Command {
			if url, ok := strings.CutPrefix(arg, "--service-account-issuer="); ok {
				out = append(out, url)
			}
		}
	}
	return out
}

func expectTwoSteps(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, defaultIssuer, issuer string) {
	t.Helper()
	sets := &appsv1.ReplicaSetList{}
	if err := k8s.List(ctx, sets, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent,
	}); err != nil {
		t.Fatal(err)
	}
	revision := func(rs appsv1.ReplicaSet) int {
		n, err := strconv.Atoi(rs.Annotations["deployment.kubernetes.io/revision"])
		if err != nil {
			t.Fatalf("ReplicaSet %s has no revision: %v", rs.Name, err)
		}
		return n
	}
	slices.SortFunc(sets.Items, func(a, b appsv1.ReplicaSet) int { return cmp.Compare(revision(a), revision(b)) })
	var templates [][]string
	for _, rs := range sets.Items {
		templates = append(templates, templateIssuers(rs.Spec.Template))
	}
	t.Logf("the API server's templates, by revision, accept the issuers %v", templates)
	signing := slices.IndexFunc(templates, func(issuers []string) bool { return len(issuers) > 0 && issuers[0] == issuer })
	switch {
	case signing < 0 || !slices.Equal(templates[signing], []string{issuer, defaultIssuer}):
		t.Errorf("no template of the API server signs with %s and accepts %s", issuer, defaultIssuer)
	case !slices.ContainsFunc(templates[:signing], func(issuers []string) bool { return slices.Equal(issuers, []string{defaultIssuer, issuer}) }):
		t.Errorf("no template of the API server accepted %s while %s signed before the first that signs with it", issuer, defaultIssuer)
	}
}

func relyingParty(t *testing.T, ca *certs.Certificate) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert)
	return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(gatewayAddress, fmt.Sprint(discoveryPort)))
		},
	}}
}

func fetch(ctx context.Context, c *http.Client, url string) (*http.Response, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp, body, err
}

func exposeDiscovery(ctx context.Context, t *testing.T, k8s client.Client) *certs.Certificate {
	t.Helper()
	ca, err := certs.NewCA("discovery-e2e", time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	serving, err := ca.Issue(certs.Profile{CommonName: discoveryHost, DNSNames: []string{discoveryHost}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := certs.CertPEM(serving.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(serving.Key)
	if err != nil {
		t.Fatal(err)
	}
	create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: discoveryGatewayNamespace}})
	create(ctx, t, k8s, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: discoveryGatewayNamespace, Name: discoveryGateway},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{corev1.TLSCertKey: cert, corev1.TLSPrivateKeyKey: key},
	})
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Namespace: discoveryGatewayNamespace, Name: discoveryGateway},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: gatewayClassName,
			Addresses:        []gatewayv1.GatewaySpecAddress{{Type: new(gatewayv1.IPAddressType), Value: gatewayAddress}},
			Listeners: []gatewayv1.Listener{{
				Name:     "https",
				Port:     discoveryPort,
				Protocol: gatewayv1.HTTPSProtocolType,
				Hostname: new(gatewayv1.Hostname(discoveryHost)),
				TLS:      &gatewayv1.ListenerTLSConfig{Mode: new(gatewayv1.TLSModeTerminate), CertificateRefs: []gatewayv1.SecretObjectReference{{Name: discoveryGateway}}},
				AllowedRoutes: &gatewayv1.AllowedRoutes{Namespaces: &gatewayv1.RouteNamespaces{
					From:     new(gatewayv1.NamespacesFromSelector),
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: discoveryNamespace}},
				}},
			}},
		},
	}
	create(ctx, t, k8s, gateway)
	route := &gatewayv1.HTTPRoute{
		ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: discoveryGateway},
		Spec: gatewayv1.HTTPRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{
				Namespace: new(gatewayv1.Namespace(discoveryGatewayNamespace)), Name: discoveryGateway, SectionName: new(gatewayv1.SectionName("https")),
			}}},
			Hostnames: []gatewayv1.Hostname{discoveryHost},
			Rules: []gatewayv1.HTTPRouteRule{{BackendRefs: []gatewayv1.HTTPBackendRef{{BackendRef: gatewayv1.BackendRef{
				BackendObjectReference: gatewayv1.BackendObjectReference{Name: release + "-discovery", Port: new(gatewayv1.PortNumber(80))},
			}}}}},
		},
	}
	create(ctx, t, k8s, route)
	until(ctx, t, 3*time.Minute, "Gateway "+discoveryGatewayNamespace+"/"+discoveryGateway+" is Programmed and HTTPRoute "+discoveryNamespace+"/"+discoveryGateway+" is Accepted", func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(gateway), gateway); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(gateway.Status.Conditions, string(gatewayv1.GatewayConditionProgrammed)); c == nil || c.Status != metav1.ConditionTrue || c.ObservedGeneration != gateway.Generation {
			return fmt.Errorf("the Gateway's Programmed is %+v", c)
		}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(route), route); err != nil {
			return err
		}
		if len(route.Status.Parents) == 0 {
			return fmt.Errorf("the HTTPRoute has no parent status")
		}
		for _, parent := range route.Status.Parents {
			for _, condition := range []gatewayv1.RouteConditionType{gatewayv1.RouteConditionAccepted, gatewayv1.RouteConditionResolvedRefs} {
				if !meta.IsStatusConditionTrue(parent.Conditions, string(condition)) {
					return fmt.Errorf("the HTTPRoute's %s is not True: %+v", condition, parent.Conditions)
				}
			}
		}
		return nil
	})
	return ca
}

func claimsOf(t *testing.T, token string) map[string]any {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("a token of %d parts", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatal(err)
	}
	return claims
}

type containerStats struct {
	Name string `json:"name"`
	CPU  struct {
		UsageNanoCores       uint64 `json:"usageNanoCores"`
		UsageCoreNanoSeconds uint64 `json:"usageCoreNanoSeconds"`
	} `json:"cpu"`
	Memory struct {
		WorkingSetBytes uint64 `json:"workingSetBytes"`
		RSSBytes        uint64 `json:"rssBytes"`
	} `json:"memory"`
}

type kubeletSummary struct {
	Pods []struct {
		PodRef struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"podRef"`
		Containers []containerStats `json:"containers"`
	} `json:"pods"`
}

func logDiscoveryUsage(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, when string) {
	t.Helper()
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(discoveryNamespace), client.MatchingLabels{"app.kubernetes.io/name": "lodia-discovery"}); err != nil {
		t.Fatal(err)
	}
	management := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())
	for _, pod := range pods.Items {
		raw, err := management.CoreV1().RESTClient().Get().AbsPath("/api/v1/nodes/" + pod.Spec.NodeName + "/proxy/stats/summary").DoRaw(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var s kubeletSummary
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatal(err)
		}
		for _, p := range s.Pods {
			if p.PodRef.Namespace != pod.Namespace || p.PodRef.Name != pod.Name {
				continue
			}
			for _, c := range p.Containers {
				t.Logf("%s, pod %s's %s: CPU %d millicores now, %.3f CPU-seconds in all; memory working set %.1f MiB, RSS %.1f MiB",
					when, pod.Name, c.Name, c.CPU.UsageNanoCores/1e6, float64(c.CPU.UsageCoreNanoSeconds)/1e9, float64(c.Memory.WorkingSetBytes)/(1<<20), float64(c.Memory.RSSBytes)/(1<<20))
			}
		}
	}
}

func TestPublicDiscoveryOnKind(t *testing.T) {
	var (
		k8s     client.Client
		access  *tenantAccess
		relying *http.Client
		tenant  *kubernetes.Clientset
		issuer  string
		before  string
		uid     string
	)
	key := client.ObjectKey{Namespace: discoveryTenant, Name: controlPlane}
	operator := "system:serviceaccount:" + operatorNamespace + ":" + release
	f := features.New("a running tenant's ServiceAccount issuer made public behind Envoy Gateway's HTTPRoute").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			relying = relyingParty(t, exposeDiscovery(ctx, t, k8s))
			createTenant(ctx, t, k8s, key, discoveryClass)
			return ctx
		}).
		Assess("the documents' write policy refuses another ServiceAccount a labelled ConfigMap in the discovery namespace and admits an unlabelled one", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: discoveryWriter}})
			create(ctx, t, k8s, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryWriter, Name: "writer"}})
			create(ctx, t, k8s, &rbacv1.Role{
				ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: discoveryWriter},
				Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"create", "delete"}}},
			})
			create(ctx, t, k8s, &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: discoveryWriter},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: discoveryWriter},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: discoveryWriter, Name: "writer"}},
			})
			as := rest.CopyConfig(cfg.Client().RESTConfig())
			as.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + discoveryWriter + ":writer", Groups: []string{"system:serviceaccounts", "system:authenticated"}}
			writer, err := client.New(as, client.Options{})
			if err != nil {
				t.Fatal(err)
			}
			refusal := "only " + operator + " writes a ConfigMap labelled " + lodiav1alpha1.ControlPlaneLabel + " here"
			until(ctx, t, time.Minute, "the write policy refuses the labelled ConfigMap", func(ctx context.Context) error {
				planted := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: "planted", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: controlPlane}},
					Data:       map[string]string{discovery.JWKSKey: `{"keys":[]}`},
				}
				err := writer.Create(ctx, planted)
				if err == nil {
					_ = k8s.Delete(ctx, planted)
					t.Fatal("another ServiceAccount created a labelled ConfigMap in the discovery namespace")
				}
				if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), refusal) {
					return err
				}
				return nil
			})
			admitted := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: "admitted"}, Data: map[string]string{"note": "unlabelled"}}
			if err := writer.Create(ctx, admitted); err != nil {
				t.Fatalf("the write policy refuses an unlabelled ConfigMap: %v", err)
			}
			if err := writer.Delete(ctx, admitted); err != nil {
				t.Fatal(err)
			}
			return ctx
		}).
		Assess("made public, the issuer takes two rollouts, through which a token signed before is never refused", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cp := &lodiav1alpha1.ControlPlane{}
			until(ctx, t, 3*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, cp)
			})
			uid, issuer = string(cp.UID), discovery.Issuer(discoveryURL, string(cp.UID))
			defaultIssuer := "https://kubernetes.default.svc." + string(cp.Spec.Networking.ClusterDomain)
			access = openTenant(ctx, t, k8s, key)
			tenant = kubernetes.NewForConfigOrDie(access.cfg)
			create(ctx, t, access.client, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: workload}})
			requested, err := tenant.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, workload, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: new(int64(3600))}}, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			before = requested.Status.Token
			if iss := claimsOf(t, before)["iss"]; iss != defaultIssuer {
				t.Fatalf("the token signed before names the issuer %v, want %s", iss, defaultIssuer)
			}
			loop := callWith(ctx, t, access.cfg, before)
			time.Sleep(2 * time.Second)
			start := time.Now()
			until(ctx, t, time.Minute, "spec.serviceAccount.discovery is Public", func(ctx context.Context) error {
				if err := k8s.Get(ctx, key, cp); err != nil {
					return err
				}
				cp.Spec.ServiceAccount = &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}
				return k8s.Update(ctx, cp)
			})
			until(ctx, t, 10*time.Minute, "the public issuer signs, the default one is kept, and Ready=True at the new generation", func(ctx context.Context) error {
				if err := controlPlaneReady(ctx, k8s, key, cp); err != nil {
					return err
				}
				listed := cp.Status.ServiceAccount.Issuers
				if len(listed) != 2 || listed[0].URL != issuer || listed[0].StoppedSigningTime != nil || listed[1].URL != defaultIssuer || listed[1].StoppedSigningTime == nil {
					return fmt.Errorf("status.serviceAccount.issuers is %+v", listed)
				}
				return nil
			})
			t.Logf("the public issuer %s signs %s after the edit, both rollouts done", issuer, time.Since(start).Round(time.Second))
			time.Sleep(2 * time.Second)
			signedBefore, askedFor := loop.end()
			signedBefore.check(t, "the token signed before")
			askedFor.check(t, "a token asked for at each tick, on a new connection")
			expectTwoSteps(ctx, t, k8s, key, defaultIssuer, issuer)
			return ctx
		}).
		Assess("both documents are served to anyone through the HTTPRoute, and go-oidc verifies a TokenRequest's token against the served key set", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			var document struct {
				Issuer  string `json:"issuer"`
				JWKSURI string `json:"jwks_uri"`
			}
			until(ctx, t, 2*time.Minute, "the discovery document is served through the HTTPRoute", func(ctx context.Context) error {
				resp, body, err := fetch(ctx, relying, issuer+discovery.ConfigurationPath)
				if err != nil {
					return err
				}
				if resp.StatusCode != http.StatusOK {
					return fmt.Errorf("GET %s answers %s: %s", issuer+discovery.ConfigurationPath, resp.Status, body)
				}
				if cache := resp.Header.Get("Cache-Control"); cache != "public, max-age=3600" {
					return fmt.Errorf("the discovery document is served with Cache-Control %q", cache)
				}
				return json.Unmarshal(body, &document)
			})
			if document.Issuer != issuer || document.JWKSURI != issuer+discovery.JWKSPath {
				t.Errorf("the discovery document names %+v, want the issuer %s and its key set", document, issuer)
			}
			if resp, _, err := fetch(ctx, relying, issuer+discovery.JWKSPath); err != nil || resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s answers %v, %v", issuer+discovery.JWKSPath, resp, err)
			}
			if resp, _, err := fetch(ctx, relying, discoveryURL+"/"+uid+"/elsewhere"); err != nil || resp.StatusCode != http.StatusNotFound || resp.Header.Get("Cache-Control") != "no-store" {
				t.Errorf("GET of another path answers %v, %v, want 404 and no-store", resp, err)
			}
			requested, err := tenant.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, workload, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
				Audiences: []string{relyingAudience}, ExpirationSeconds: new(int64(600)),
			}}, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			verifying := oidc.ClientContext(ctx, relying)
			provider, err := oidc.NewProvider(verifying, issuer)
			if err != nil {
				t.Fatal(err)
			}
			token, err := provider.VerifierContext(verifying, &oidc.Config{ClientID: relyingAudience}).Verify(verifying, requested.Status.Token)
			if err != nil {
				t.Fatalf("go-oidc refuses the TokenRequest's token against the served key set: %v", err)
			}
			if want := "system:serviceaccount:" + metav1.NamespaceDefault + ":" + workload; token.Subject != want || token.Issuer != issuer {
				t.Errorf("go-oidc verified the subject %s of the issuer %s, want %s of %s", token.Subject, token.Issuer, want, issuer)
			}
			kept, err := kubernetes.NewForConfig(&rest.Config{Host: access.cfg.Host, TLSClientConfig: rest.TLSClientConfig{CAData: access.cfg.CAData}, BearerToken: before})
			if err != nil {
				t.Fatal(err)
			}
			if review, err := kept.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{}); err != nil || review.Status.UserInfo.Username != "system:serviceaccount:"+metav1.NamespaceDefault+":"+workload {
				t.Errorf("the token signed before the change logs in as %+v, %v", review, err)
			}
			return ctx
		}).
		Assess("the discovery server's CPU and memory, before and after 1,000 fetches through the HTTPRoute", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			logDiscoveryUsage(ctx, t, cfg, k8s, "before")
			start := time.Now()
			for i := range 1000 {
				path := discovery.ConfigurationPath
				if i%2 == 1 {
					path = discovery.JWKSPath
				}
				resp, _, err := fetch(ctx, relying, issuer+path)
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("fetch %d answers %v, %v", i, resp, err)
				}
			}
			t.Logf("1,000 fetches through the HTTPRoute took %s", time.Since(start).Round(time.Millisecond))
			time.Sleep(20 * time.Second)
			logDiscoveryUsage(ctx, t, cfg, k8s, "after")
			return ctx
		}).
		Assess("deleting the ControlPlane deletes its documents", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if err := deleteControlPlane(ctx, k8s, key); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 3*time.Minute, "the ControlPlane and its documents are gone", func(ctx context.Context) error {
				if err := gone(k8s.Get(ctx, key, &lodiav1alpha1.ControlPlane{})); err != nil {
					return err
				}
				return gone(k8s.Get(ctx, client.ObjectKey{Namespace: discoveryNamespace, Name: uid}, &corev1.ConfigMap{}))
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, discoveryClass)
			if k8s == nil {
				return ctx
			}
			for _, obj := range []client.Object{
				&gatewayv1.HTTPRoute{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: discoveryGateway}},
				&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: discoveryWriter}},
				&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: discoveryWriter}},
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: discoveryWriter}},
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: discoveryGatewayNamespace}},
			} {
				if err := client.IgnoreNotFound(k8s.Delete(ctx, obj)); err != nil {
					t.Error(err)
				}
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
