// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"go.lodia.io/lodia/internal/certs"
)

func TestAControlPlaneKeepsItsTenantClientWhileItsKubeconfigStays(t *testing.T) {
	clients := NewClients(Options{Connections: 1, Timeout: time.Minute})
	key := types.NamespacedName{Namespace: "team-a", Name: "dev"}
	kubeconfig := func(server string) []byte {
		t.Helper()
		out, err := clientcmd.Write(clientcmdapi.Config{
			Clusters:       map[string]*clientcmdapi.Cluster{"tenant": {Server: server}},
			AuthInfos:      map[string]*clientcmdapi.AuthInfo{"lodia": {Token: "token"}},
			Contexts:       map[string]*clientcmdapi.Context{"tenant": {Cluster: "tenant", AuthInfo: "lodia"}},
			CurrentContext: "tenant",
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	of := func(server string) *Client {
		t.Helper()
		c, err := clients.Of(key, kubeconfig(server))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := of("https://dev-kube-apiserver.team-a.svc:443")
	if of("https://dev-kube-apiserver.team-a.svc:443") != first {
		t.Error("the same kubeconfig built a second client")
	}
	second := of("https://dev-kube-apiserver.team-a.svc:6443")
	if second == first {
		t.Error("a new kubeconfig kept the previous client")
	}

	clients.Forget(key)
	if of("https://dev-kube-apiserver.team-a.svc:6443") == second {
		t.Error("a forgotten ControlPlane kept its client")
	}
}

func TestAKubeconfigThatNamesAFileOrAProgramIsRefusedBeforeAnythingIsOpened(t *testing.T) {
	const content = "the operator's own token"
	existing := filepath.Join(writeFiles(t, map[string][]byte{"token": []byte(content)}), "token")
	missing := filepath.Join(t.TempDir(), "missing")
	for _, c := range []struct {
		field, value string
		set          func(*clientcmdapi.AuthInfo, *clientcmdapi.Cluster)
	}{
		{"tokenFile", existing, func(u *clientcmdapi.AuthInfo, _ *clientcmdapi.Cluster) { u.TokenFile = existing }},
		{"exec", missing, func(u *clientcmdapi.AuthInfo, _ *clientcmdapi.Cluster) {
			u.Exec = &clientcmdapi.ExecConfig{Command: missing, APIVersion: "client.authentication.k8s.io/v1", InteractiveMode: clientcmdapi.NeverExecInteractiveMode}
		}},
		{"auth-provider", missing, func(u *clientcmdapi.AuthInfo, _ *clientcmdapi.Cluster) {
			u.AuthProvider = &clientcmdapi.AuthProviderConfig{Name: "oidc", Config: map[string]string{"idp-certificate-authority": missing}}
		}},
		{"client-certificate", missing, func(u *clientcmdapi.AuthInfo, _ *clientcmdapi.Cluster) { u.ClientCertificate = missing }},
		{"client-key", missing, func(u *clientcmdapi.AuthInfo, _ *clientcmdapi.Cluster) { u.ClientKey = missing }},
		{"certificate-authority", missing, func(_ *clientcmdapi.AuthInfo, c *clientcmdapi.Cluster) { c.CertificateAuthority = missing }},
	} {
		for _, entry := range []string{"current", "other"} {
			t.Run(c.field+" in the "+entry+" entry", func(t *testing.T) {
				users := map[string]*clientcmdapi.AuthInfo{"current": {}, "other": {}}
				clusters := map[string]*clientcmdapi.Cluster{"current": {Server: "https://tenant.example"}, "other": {Server: "https://other.example"}}
				c.set(users[entry], clusters[entry])
				kubeconfig, err := clientcmd.Write(clientcmdapi.Config{
					Clusters:       clusters,
					AuthInfos:      users,
					Contexts:       map[string]*clientcmdapi.Context{"current": {Cluster: "current", AuthInfo: "current"}},
					CurrentContext: "current",
				})
				if err != nil {
					t.Fatal(err)
				}
				cfg, err := Config(kubeconfig)
				if cfg != nil {
					t.Errorf("Config returned a config for %s, with the token %q", cfg.Host, cfg.BearerToken)
				}
				if err == nil || !strings.Contains(err.Error(), c.field) || strings.Contains(err.Error(), c.value) || strings.Contains(err.Error(), content) {
					t.Errorf("Config returned the error %v, want one that names %s and not what it holds", err, c.field)
				}
			})
		}
	}
}

func TestTheRefusalOfAKubeconfigIsTheSameAtEachTry(t *testing.T) {
	kubeconfig, err := clientcmd.Write(clientcmdapi.Config{
		Clusters:  map[string]*clientcmdapi.Cluster{"tenant": {Server: "https://tenant.example", CertificateAuthority: "/ca.crt"}},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{"a": {TokenFile: "/token"}, "b": {ClientKey: "/tls.key"}, "c": {TokenFile: "/token"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		const want = "the kubeconfig has certificate-authority, client-key, tokenFile, and Lodia opens no file and runs no program that a kubeconfig names"
		if _, err := Config(kubeconfig); err == nil || err.Error() != want {
			t.Fatalf("Config returned the error %v, want %s", err, want)
		}
	}
}

func TestTheErrorOfAKubeconfigThatClientGoRefusesQuotesNothingOfIt(t *testing.T) {
	const user = `{"name": "lodia", "user": {"token": "sesame"}}`
	for name, kubeconfig := range map[string]string{
		"a user twice": `{"kind": "Config", "apiVersion": "v1", "users": [` + user + `, ` + user + `]}`,
		"a proxy of an unknown scheme": `{"kind": "Config", "apiVersion": "v1", "current-context": "tenant", "users": [` + user + `], ` +
			`"clusters": [{"name": "tenant", "cluster": {"server": "https://tenant.example", "proxy-url": "ftp://lodia:sesame@proxy.example"}}], ` +
			`"contexts": [{"name": "tenant", "context": {"cluster": "tenant", "user": "lodia"}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Config([]byte(kubeconfig)); err == nil || strings.Contains(err.Error(), "sesame") {
				t.Errorf("Config returned the error %v, want one that does not quote the token or the password", err)
			}
		})
	}
}

func TestANullEntryOfAKubeconfigIsPassedOver(t *testing.T) {
	const entries = `{"kind": "Config", "apiVersion": "__internal", "current-context": "tenant", ` +
		`"users": {"lodia": {%s}, "null": null}, "clusters": {"tenant": {"server": "https://tenant.example"}, "null": null}, ` +
		`"contexts": {"tenant": {"cluster": "tenant", "user": "lodia"}, "null": null}}`
	cfg, err := Config(fmt.Appendf(nil, entries, `"token": "sesame"`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "https://tenant.example" || cfg.BearerToken != "sesame" {
		t.Errorf("Config returned %s with the token %q, want what the other entries hold", cfg.Host, cfg.BearerToken)
	}
	for range 100 {
		if _, err := Config(fmt.Appendf(nil, entries, `"tokenFile": "/token"`)); err == nil || !strings.Contains(err.Error(), "tokenFile") {
			t.Fatalf("Config returned the error %v, want one that names tokenFile whichever entry comes first", err)
		}
	}
}

func TestTheKubeconfigThatLodiaWritesIsUsed(t *testing.T) {
	const server = "https://dev-kube-apiserver.team-a.svc:443"
	kubeconfig, err := certs.Kubeconfig("dev", server, "lodia:operator", []byte("ca"), []byte("certificate"), []byte("key"), true)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := Config(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != server || string(cfg.CAData) != "ca" || string(cfg.CertData) != "certificate" || string(cfg.KeyData) != "key" {
		t.Errorf("Config returned %s with the CA %q, the certificate %q and the key %q, want what the kubeconfig holds", cfg.Host, cfg.CAData, cfg.CertData, cfg.KeyData)
	}
}

func TestTheDialFunctionOfAClientGetsAContextThatEndsWithinTimeoutWhicheverDialFunctionItIs(t *testing.T) {
	const timeout = 7 * time.Second
	for _, c := range []struct {
		name   string
		parent func() (context.Context, context.CancelFunc)
		most   time.Duration
	}{
		{"net/http's context, with no deadline", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, timeout},
		{"a context that ends sooner", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Second)
		}, time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			var left time.Duration
			var bounded bool
			opts := Options{Timeout: timeout, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
				deadline, ok := ctx.Deadline()
				bounded, left = ok, time.Until(deadline)
				return nil, errors.New("no connection")
			}}
			ctx, cancel := c.parent()
			defer cancel()
			if _, err := opts.dialContext(ctx, "tcp", "tenant.example:6443"); err == nil {
				t.Fatal("the dial function that refuses returned a connection")
			}
			if !bounded || left <= 0 || left > c.most {
				t.Errorf("the dial function got a context that ends in %v, bounded %t, want one that ends in at most %v", left, bounded, c.most)
			}
		})
	}
}

func TestTheProductionDialerOfAClientIsBoundByTimeoutWhenNoDialFunctionIsSet(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	for _, c := range []struct {
		timeout  time.Duration
		connects bool
	}{
		{time.Nanosecond, false},
		{time.Minute, true},
	} {
		conn, err := Options{Timeout: c.timeout}.dialContext(context.Background(), "tcp", listener.Addr().String())
		if conn != nil {
			_ = conn.Close()
		}
		if (err == nil) != c.connects {
			t.Errorf("a dial of a Timeout of %v to a listener that answers ended in %v, want a connection: %t", c.timeout, err, c.connects)
		}
	}
}

func TestAForgottenControlPlaneAndAReplacedKubeconfigCloseTheIdleConnectionsOfTheirClient(t *testing.T) {
	var open atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{}`)) }))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		default:
		}
	}
	server.Start()
	defer server.Close()
	kubeconfig := func(token string) []byte {
		t.Helper()
		out, err := clientcmd.Write(clientcmdapi.Config{
			Clusters:       map[string]*clientcmdapi.Cluster{"tenant": {Server: server.URL}},
			AuthInfos:      map[string]*clientcmdapi.AuthInfo{"lodia": {Token: token}},
			Contexts:       map[string]*clientcmdapi.Context{"tenant": {Cluster: "tenant", AuthInfo: "lodia"}},
			CurrentContext: "tenant",
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	clients := NewClients(Options{Connections: 1, Timeout: time.Minute})
	key := types.NamespacedName{Namespace: "team-a", Name: "dev"}
	read := func(token string) {
		t.Helper()
		c, err := clients.Of(key, kubeconfig(token))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Do(t.Context(), c.Get().AbsPath("/healthz")); err != nil {
			t.Fatal(err)
		}
	}
	idle := func(want int32, what string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for open.Load() != want {
			if time.Now().After(deadline) {
				t.Fatalf("%d connections are open %s, want %d", open.Load(), what, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	read("first")
	idle(1, "after a read")
	read("second")
	idle(1, "after a read through a replaced kubeconfig: the first client's must close")
	clients.Forget(key)
	idle(0, "after the ControlPlane is forgotten")
}

func writeFiles(t *testing.T, files map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestACAAndAClientPairByPathGetTheBoundsTheyGetByDataAndLeaveTheCallersConfigAsItIs(t *testing.T) {
	ca, err := certs.NewCA("cluster", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue(certs.Profile{CommonName: "system:konnectivity-server", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := certs.CertPEM(leaf.Cert)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, err := certs.KeyPEM(leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	dir := writeFiles(t, map[string][]byte{"ca.crt": caPEM, "tls.crt": certPEM, "tls.key": keyPEM})
	const connections, timeout = 3, 7 * time.Second
	for _, c := range []struct {
		name string
		tls  rest.TLSClientConfig
	}{
		{"by data", rest.TLSClientConfig{CAData: caPEM, CertData: certPEM, KeyData: keyPEM}},
		{"the CA by path", rest.TLSClientConfig{CAFile: filepath.Join(dir, "ca.crt"), CertData: certPEM, KeyData: keyPEM}},
		{"the pair by path", rest.TLSClientConfig{CAData: caPEM, CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key")}},
		{"all by path", rest.TLSClientConfig{CAFile: filepath.Join(dir, "ca.crt"), CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key")}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := &rest.Config{Host: "https://dev-kube-apiserver.team-a.svc:443", TLSClientConfig: c.tls}
			client, err := New(cfg, Options{Connections: connections, Timeout: timeout})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.Close)
			if !reflect.DeepEqual(cfg.TLSClientConfig, c.tls) {
				t.Error("New changed the TLS settings of the caller's config")
			}
			bottom := client.HTTP().Transport
			for {
				wrapped, ok := bottom.(utilnet.RoundTripperWrapper)
				if !ok {
					break
				}
				bottom = wrapped.WrappedRoundTripper()
			}
			transport, ok := bottom.(*http.Transport)
			if !ok {
				t.Fatalf("the transport below the client is a %T, want an *http.Transport", bottom)
			}
			if transport.MaxConnsPerHost != connections || transport.MaxIdleConnsPerHost != IdleConnections ||
				transport.MaxResponseHeaderBytes != MaxResponseHeaderBytes || transport.TLSHandshakeTimeout != timeout {
				t.Errorf("the client has %d connections, %d idle, %d bytes of headers and a handshake of %s, want %d, %d, %d and %s",
					transport.MaxConnsPerHost, transport.MaxIdleConnsPerHost, transport.MaxResponseHeaderBytes, transport.TLSHandshakeTimeout,
					connections, IdleConnections, MaxResponseHeaderBytes, timeout)
			}
		})
	}
}

func TestNewRefusesATransportItCannotBoundAsClientGoBuildsForACAFileOfNoBytes(t *testing.T) {
	dir := writeFiles(t, map[string][]byte{"ca.crt": nil})
	cfg := &rest.Config{Host: "https://dev-kube-apiserver.team-a.svc:443", TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(dir, "ca.crt")}}
	if client, err := New(cfg, Options{Connections: 1, Timeout: time.Minute}); !errors.Is(err, errUnbounded) {
		if client != nil {
			client.Close()
		}
		t.Fatalf("New returned %v, want the refusal of a transport it cannot bound", err)
	}
}
