// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"gopkg.in/natefinch/lumberjack.v2"
	"k8s.io/client-go/rest"

	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/testetcd"
	"go.lodia.io/lodia/internal/volumewatch"
)

const (
	runMainEnv        = "LODIA_EXEC_TEST_RUN_MAIN"
	terminationLogEnv = "LODIA_EXEC_TEST_TERMINATION_LOG"
)

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		return
	}
	if path, ok := os.LookupEnv(terminationLogEnv); ok {
		if path != "" && redirectStderr(path) != nil {
			os.Exit(3)
		}
		if os.Args[1] == "panic" {
			panic("forced")
		}
		os.Exit(run(os.Args[1:], os.Stderr))
	}
	os.Exit(m.Run())
}

func TestUsageExitsTwo(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no mode", nil, "usage"},
		{"an unknown mode", []string{"tunnel"}, "usage"},
		{"a stray argument", []string{"probe", "--socket=s", "stray"}, "stray"},
		{"serve without --listen", []string{"serve", "--hostname=h", "--cert-dir=c", "--client-ca=a", "--upstream=u:1", "--health-probe-bind-address=p:1"}, "--listen"},
		{"serve without --hostname", []string{"serve", "--listen=l:1", "--cert-dir=c", "--client-ca=a", "--upstream=u:1", "--health-probe-bind-address=p:1"}, "--hostname"},
		{"serve without --cert-dir", []string{"serve", "--listen=l:1", "--hostname=h", "--client-ca=a", "--upstream=u:1", "--health-probe-bind-address=p:1"}, "--cert-dir"},
		{"serve without --client-ca", []string{"serve", "--listen=l:1", "--hostname=h", "--cert-dir=c", "--upstream=u:1", "--health-probe-bind-address=p:1"}, "--client-ca"},
		{"serve without --upstream", []string{"serve", "--listen=l:1", "--hostname=h", "--cert-dir=c", "--client-ca=a", "--health-probe-bind-address=p:1"}, "--upstream"},
		{"serve without --health-probe-bind-address", []string{"serve", "--listen=l:1", "--hostname=h", "--cert-dir=c", "--client-ca=a", "--upstream=u:1"}, "--health-probe-bind-address"},
		{"addr without --address", []string{"addr"}, "--address"},
		{"addr without --address, checking", []string{"addr", "--check"}, "--address"},
		{"addr with no IP", []string{"addr", "--address=tunnel.lodia.test"}, "--address"},
		{"proxy without --listen", []string{"proxy", "--upstream=u:1", "--cert-dir=c", "--ca=a", "--socket=s"}, "--listen"},
		{"proxy without --upstream", []string{"proxy", "--listen=l:1", "--cert-dir=c", "--ca=a", "--socket=s"}, "--upstream"},
		{"proxy without the tunnel and without --listen", []string{"proxy", "--upstream=u:1", "--ca=a", "--socket=s"}, "--listen"},
		{"proxy without the tunnel and without --upstream", []string{"proxy", "--listen=l:1", "--ca=a", "--socket=s"}, "--upstream"},
		{"proxy without the tunnel and without --socket", []string{"proxy", "--listen=l:1", "--upstream=u:1", "--ca=a"}, "--socket"},
		{"proxy without the tunnel and with an upstream without a port", []string{"proxy", "--listen=l:1", "--upstream=u", "--ca=a", "--socket=s"}, "--upstream"},
		{"proxy without the tunnel and without --ca", []string{"proxy", "--listen=l:1", "--upstream=u:1", "--socket=s"}, "--ca"},
		{"proxy without --ca", []string{"proxy", "--listen=l:1", "--upstream=u:1", "--cert-dir=c", "--socket=s"}, "--ca"},
		{"proxy without --socket", []string{"proxy", "--listen=l:1", "--upstream=u:1", "--cert-dir=c", "--ca=a"}, "--socket"},
		{"proxy with an upstream without a port", []string{"proxy", "--listen=l:1", "--upstream=u", "--cert-dir=c", "--ca=a", "--socket=s"}, "--upstream"},
		{"probe without --socket", []string{"probe"}, "--socket"},
		{"probe --ready without --socket", []string{"probe", "--ready"}, "--socket"},
		{"install without a path", []string{"install"}, "install <path>"},
		{"wait-etcd without a command", []string{"wait-etcd"}, "--etcd-servers"},
		{"wait without --kubeconfig", []string{"wait", "--", "sh"}, "--kubeconfig"},
		{"wait without a command", []string{"wait", "--kubeconfig=k"}, "command"},
		{"audit without --file", []string{"audit", "--position=p"}, "--file"},
		{"audit without --position", []string{"audit", "--file=f"}, "--position"},
		{"discovery without --url", []string{"discovery", "--namespace=n", "--listen=l:1", "--probe-listen=p:1"}, "--url"},
		{"discovery without --namespace", []string{"discovery", "--url=https://oidc.lodia.test", "--listen=l:1", "--probe-listen=p:1"}, "--namespace"},
		{"discovery without --listen", []string{"discovery", "--url=https://oidc.lodia.test", "--namespace=n", "--probe-listen=p:1"}, "--listen"},
		{"discovery without --probe-listen", []string{"discovery", "--url=https://oidc.lodia.test", "--namespace=n", "--listen=l:1"}, "--probe-listen"},
		{"discovery with a port in --url", []string{"discovery", "--url=https://oidc.lodia.test:443", "--namespace=n", "--listen=l:1", "--probe-listen=p:1"}, "--url"},
		{"discovery with a trailing / in --url", []string{"discovery", "--url=https://oidc.lodia.test/", "--namespace=n", "--listen=l:1", "--probe-listen=p:1"}, "--url"},
		{"discovery with http in --url", []string{"discovery", "--url=http://oidc.lodia.test", "--namespace=n", "--listen=l:1", "--probe-listen=p:1"}, "--url"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr strings.Builder
			if code := run(tc.args, &stderr); code != exitUsage {
				t.Fatalf("exit %d, want %d; %s", code, exitUsage, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr %q does not name %q", stderr.String(), tc.want)
			}
		})
	}
}

func TestDiscoveryOutsideAClusterExitsOne(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	var stderr strings.Builder
	if code := run([]string{"discovery", "--url=https://oidc.lodia.test", "--namespace=n", "--listen=l:1", "--probe-listen=p:1"}, &stderr); code != exitFailed {
		t.Fatalf("exit %d, want %d; %s", code, exitFailed, stderr.String())
	}
}

func TestHelpExitsZero(t *testing.T) {
	if code := run([]string{"serve", "-h"}, io.Discard); code != 0 {
		t.Fatalf("exit %d", code)
	}
}

func TestAddrCheckAnswersOnLinuxAndFailsElsewhere(t *testing.T) {
	onLo := exitFailed
	if runtime.GOOS == "linux" {
		onLo = 0
	}
	if code := run([]string{"addr", "--address=127.0.0.1", "--check"}, io.Discard); code != onLo {
		t.Fatalf("exit %d for an address on lo, want %d", code, onLo)
	}
	if code := run([]string{"addr", "--address=192.0.2.1", "--check"}, io.Discard); code != exitFailed {
		t.Fatalf("exit %d for an address not on lo", code)
	}
}

func TestProbeWithNoSocketExitsOne(t *testing.T) {
	if code := run([]string{"probe", "--socket=" + filepath.Join(t.TempDir(), "s")}, io.Discard); code != exitFailed {
		t.Fatalf("exit %d", code)
	}
}

func command(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), runMainEnv+"=1")
	return cmd
}

func start(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	cmd := command(t, args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("%v:\n%s", args, stderr.String())
		}
	})
	return cmd
}

func exitCode(t *testing.T, args ...string) int {
	t.Helper()
	return exitOf(t, command(t, args...).Run())
}

func writeDir(t *testing.T, files map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func pairDir(t *testing.T, leaf *certs.Certificate) string {
	t.Helper()
	cert, err := certs.CertPEM(leaf.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	return writeDir(t, map[string][]byte{"tls.crt": cert, "tls.key": key})
}

func caDir(t *testing.T, ca *certs.Certificate) string {
	t.Helper()
	cert, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	return writeDir(t, map[string][]byte{"ca.crt": cert})
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestTheModesWorkUnderTheirFlags(t *testing.T) {
	cluster, err := certs.NewCA("cluster", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	tunnelCA, err := certs.NewCA("tunnel", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	servingLeaf, err := cluster.Issue(certs.Profile{CommonName: "localhost", DNSNames: []string{"localhost"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	clientLeaf, err := tunnelCA.Issue(certs.Profile{CommonName: "tunnel-client", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = upstream.Close() }()
	go func() {
		for {
			c, err := upstream.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(c, c)
			}()
		}
	}()

	serveListen, health, proxyListen := freeAddr(t), freeAddr(t), freeAddr(t)
	_, servePort, err := net.SplitHostPort(serveListen)
	if err != nil {
		t.Fatal(err)
	}
	socketDir, err := os.MkdirTemp("/tmp", "lodia-exec-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socket := filepath.Join(socketDir, "health.sock")

	if code := exitCode(t, "probe", "--socket="+socket); code != exitFailed {
		t.Fatalf("probe before proxy exits %d", code)
	}

	serve := start(t, "serve",
		"--listen="+serveListen, "--hostname=localhost", "--cert-dir="+pairDir(t, servingLeaf), "--client-ca="+caDir(t, tunnelCA),
		"--upstream="+upstream.Addr().String(), "--health-probe-bind-address="+health)
	eventually(t, "/healthz", func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+health+"/healthz", http.NoBody)
		if err != nil {
			return false
		}
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode == http.StatusOK
	})

	proxy := start(t, "proxy",
		"--listen="+proxyListen, "--upstream="+net.JoinHostPort("localhost", servePort), "--cert-dir="+pairDir(t, clientLeaf), "--ca="+caDir(t, cluster), "--socket="+socket)
	eventually(t, "probe", func() bool { return exitCode(t, "probe", "--socket="+socket) == 0 })

	echoed := func() error {
		c, err := net.DialTimeout("tcp", proxyListen, 10*time.Second)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		if _, err := c.Write([]byte("ping")); err != nil {
			return err
		}
		got := make([]byte, 4)
		_, err = io.ReadFull(c, got)
		return err
	}
	eventually(t, "a byte through proxy and serve", func() bool { return echoed() == nil })

	refused := &tls.Config{ServerName: "localhost", RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS13}
	refused.RootCAs.AddCert(cluster.Cert)
	raw, err := net.DialTimeout("tcp", serveListen, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	c := tls.Client(raw, refused)
	if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("ping")); err == nil {
		_, err = c.Read(make([]byte, 1))
		if err == nil {
			t.Fatal("serve took a session with no client certificate")
		}
	}

	for name, cmd := range map[string]*exec.Cmd{"proxy": proxy, "serve": serve} {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		exited := make(chan error, 1)
		go func() { exited <- cmd.Wait() }()
		select {
		case err := <-exited:
			if err != nil {
				t.Fatalf("%s exited with %v on SIGTERM", name, err)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s did not exit on SIGTERM", name)
		}
	}
	if code := exitCode(t, "probe", "--socket="+socket); code != exitFailed {
		t.Fatalf("probe after proxy exits %d", code)
	}
}

func startProxyTo(t *testing.T, upstream string, ca *certs.Certificate) string {
	t.Helper()
	socketDir, err := os.MkdirTemp("/tmp", "lodia-exec-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socket := filepath.Join(socketDir, "health.sock")
	start(t, "proxy", "--listen="+freeAddr(t), "--upstream="+upstream, "--ca="+caDir(t, ca), "--socket="+socket)
	eventually(t, "probe", func() bool { return exitCode(t, "probe", "--socket="+socket) == 0 })
	return socket
}

func TestProbeReadyAnswersByTheProxysUpstreamAndPrintsTheCause(t *testing.T) {
	cluster, err := certs.NewCA("cluster", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := cluster.Issue(certs.Profile{CommonName: "kube-apiserver", IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := certs.CertPEM(leaf.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	apiServer, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = apiServer.Close() }()
	go func() {
		for {
			c, err := apiServer.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(io.Discard, c)
			}()
		}
	}()

	working := startProxyTo(t, apiServer.Addr().String(), cluster)
	if out, err := command(t, "probe", "--socket="+working, "--ready").CombinedOutput(); err != nil {
		t.Fatalf("probe --ready of a proxy with a working upstream: %v, %s", err, out)
	}

	const refused = "127.0.0.1:1"
	broken := startProxyTo(t, refused, cluster)
	cmd := command(t, "probe", "--socket="+broken, "--ready")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != exitFailed || !strings.Contains(string(out), "connection refused") {
		t.Fatalf("probe --ready of a proxy whose upstream %s refuses: %v, output %q, want exit %d naming the refusal", refused, err, out, exitFailed)
	}
}

func TestTheGateExitsZeroAtOnceOnWhatItCannotOutwait(t *testing.T) {
	const metrics = "http://127.0.0.1:1/metrics"
	missing := filepath.Join(t.TempDir(), "kubeconfig")
	broken := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(broken, []byte("clusters: [nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"an unknown flag", []string{"gate", "--nope"}, "the flags do not parse"},
		{"a stray argument", []string{"gate", "--kubeconfig=" + broken, "stray"}, "the flags do not parse"},
		{"no kubeconfig", []string{"gate"}, "--kubeconfig is required"},
		{"no metrics", []string{"gate", "--kubeconfig=" + broken}, "--metrics is required"},
		{"a kubeconfig that is not there", []string{"gate", "--kubeconfig=" + missing, "--metrics=" + metrics}, "the kubeconfig does not load"},
		{"a kubeconfig that does not parse", []string{"gate", "--kubeconfig=" + broken, "--metrics=" + metrics}, "the kubeconfig does not load"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr strings.Builder
			start := time.Now()
			if code := run(tc.args, &stderr); code != 0 || time.Since(start) > time.Second {
				t.Fatalf("exit %d after %s, want 0 at once; %s", code, time.Since(start), stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr %q does not say %q", stderr.String(), tc.want)
			}
		})
	}
}

type slowListener struct {
	net.Listener
	delay time.Duration
}

func (l slowListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		time.Sleep(l.delay)
	}
	return c, err
}

func gateAgainstATenant(t *testing.T, handshakeAfter time.Duration) (stderr string, took time.Duration, asked []string) {
	t.Helper()
	ca, err := certs.NewCA("cluster", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	serving, err := ca.Issue(certs.Profile{CommonName: "kube-apiserver", IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	client, err := ca.Issue(certs.Profile{CommonName: "system:konnectivity-server", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert)
	requests := make(chan string, 8)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.TLS.PeerCertificates[0].Subject.CommonName + " " + r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
	}))
	server.Listener = slowListener{server.Listener, handshakeAfter}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{serving.Cert.Raw}, PrivateKey: serving.Key}}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()

	kubeconfig, err := certs.Kubeconfig("default", server.URL, "konnectivity-server", nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, _ := certs.CertPEM(ca.Cert)
	certPEM, _ := certs.CertPEM(client.Cert)
	keyPEM, err := certs.KeyPEM(client.Key)
	if err != nil {
		t.Fatal(err)
	}
	dir := writeDir(t, map[string][]byte{"kubeconfig": kubeconfig, "ca.crt": caPEM, "tls.crt": certPEM, "tls.key": keyPEM})
	t.Chdir(t.TempDir())
	var log strings.Builder
	start := time.Now()
	if code := run([]string{"gate", "--kubeconfig=" + filepath.Join(dir, "kubeconfig"), "--metrics=http://127.0.0.1:1/metrics"}, &log); code != 0 {
		t.Fatalf("exit %d, want 0; %s", code, log.String())
	}
	took = time.Since(start)
	close(requests)
	for r := range requests {
		asked = append(asked, r)
	}
	return log.String(), took, asked
}

func TestTheGateReachesTheAPIServerThroughTheKubeconfigByItsPath(t *testing.T) {
	stderr, took, asked := gateAgainstATenant(t, 0)
	if took > 5*time.Second {
		t.Errorf("the gate exited after %s, want at once", took)
	}
	if !strings.Contains(stderr, `"reason":"no ready agent"`) {
		t.Errorf("the gate logged %q, want its exit on no ready agent, read through the kubeconfig", stderr)
	}
	if want := []string{
		"system:konnectivity-server /apis/apps/v1/namespaces/kube-system/daemonsets/konnectivity-agent",
		"system:konnectivity-server /apis/apps/v1/namespaces/kube-system/deployments/konnectivity-agent",
	}; strings.Join(asked, "\n") != strings.Join(want, "\n") {
		t.Errorf("the API server was asked %q, want %q", asked, want)
	}
}

func TestTheGateTakesAnAnswerAfterATLSHandshakeLongerThanASecond(t *testing.T) {
	handshakeAfter := 1500 * time.Millisecond
	stderr, took, _ := gateAgainstATenant(t, handshakeAfter)
	if !strings.Contains(stderr, `"reason":"no ready agent"`) || took < handshakeAfter {
		t.Errorf("the gate logged %q after %s, want its exit on no ready agent once the handshake ends after %s", stderr, took, handshakeAfter)
	}
}

var waits = map[string]func(context.Context, []string, io.Writer) int{
	"wait": func(ctx context.Context, args []string, stderr io.Writer) int {
		return wait(ctx, args, stderr, slog.New(slog.NewJSONHandler(stderr, nil)))
	},
	"wait-etcd": func(ctx context.Context, args []string, stderr io.Writer) int {
		return waitEtcd(ctx, args, slog.New(slog.NewJSONHandler(stderr, nil)))
	},
}

func waiting(t *testing.T, args ...string) (*syncBuffer, <-chan []string) {
	t.Helper()
	ran := make(chan []string, 1)
	execute = func(path string, command, environ []string) error {
		if !slices.Equal(environ, os.Environ()) {
			t.Errorf("%s ran its command in %q, want its own environment", args[0], environ)
		}
		ran <- append([]string{path}, command...)
		return nil
	}
	t.Cleanup(func() { execute = syscall.Exec })
	log := &syncBuffer{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if code := waits[args[0]](t.Context(), args[1:], log); code != 0 {
			t.Errorf("%s exited %d: %s", args[0], code, log.String())
		}
	}()
	t.Cleanup(func() { <-done })
	return log, ran
}

func expectRun(t *testing.T, log *syncBuffer, ran <-chan []string, awaited string, within time.Duration, command ...string) {
	t.Helper()
	select {
	case got := <-ran:
		if sh, err := exec.LookPath("sh"); err != nil || !slices.Equal(got, append([]string{sh}, command...)) {
			t.Errorf("the wait ran %q, want %q, %v", got, command, err)
		}
		if over := `"msg":"the wait is over","for":"` + awaited + `"`; !strings.Contains(log.String(), over) {
			t.Errorf("the wait logged %s, want %s in it", log.String(), over)
		}
	case <-time.After(within):
		t.Errorf("the wait ran nothing within %s: %s", within, log.String())
	}
}

func TestWaitRunsItsCommandOnTheFirstAnswerWhateverItsStatusAndNotBefore(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := certs.Kubeconfig("default", "http://"+address, "kube-scheduler", nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	dir := writeDir(t, map[string][]byte{"kubeconfig": kubeconfig, "ca.crt": nil, "tls.crt": nil, "tls.key": nil})
	command := []string{"sh", "-c", "--kubeconfig=its own"}
	log, ran := waiting(t, append([]string{"wait", "--kubeconfig=" + filepath.Join(dir, "kubeconfig"), "--"}, command...)...)
	select {
	case got := <-ran:
		t.Fatalf("wait ran %q while nothing listened: %s", got, log.String())
	case <-time.After(2 * time.Second):
	}
	listener, err = net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	server.Listener = listener
	server.Start()
	defer server.Close()
	expectRun(t, log, ran, "kube-apiserver", 20*time.Second, command...)
}

func TestWaitReadsAReplacedCAAndTakesASlowHandshake(t *testing.T) {
	now := time.Now()
	old, err := certs.NewCA("cluster", now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := certs.NewCA("cluster", now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	serving, err := ca.Issue(certs.Profile{CommonName: "kube-apiserver", IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	client, err := ca.Issue(certs.Profile{CommonName: "system:kube-scheduler", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Listener = slowListener{server.Listener, 5500 * time.Millisecond}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{serving.Cert.Raw}, PrivateKey: serving.Key}}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()
	kubeconfig, err := certs.Kubeconfig("default", server.URL, "kube-scheduler", nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	oldPEM, _ := certs.CertPEM(old.Cert)
	caPEM, _ := certs.CertPEM(ca.Cert)
	certPEM, _ := certs.CertPEM(client.Cert)
	keyPEM, err := certs.KeyPEM(client.Key)
	if err != nil {
		t.Fatal(err)
	}
	dir := writeDir(t, map[string][]byte{"kubeconfig": kubeconfig, "ca.crt": oldPEM, "new.crt": caPEM, "tls.crt": certPEM, "tls.key": keyPEM})
	command := []string{"sh", "-c", "--kubeconfig=its own"}
	log, ran := waiting(t, append([]string{"wait", "--kubeconfig=" + filepath.Join(dir, "kubeconfig"), "--"}, command...)...)
	for deadline := time.Now().Add(30 * time.Second); !strings.Contains(log.String(), "unknown authority"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("wait logged %q, want the CA it does not know", log.String())
		}
	}
	if err := os.Rename(filepath.Join(dir, "new.crt"), filepath.Join(dir, "ca.crt")); err != nil {
		t.Fatal(err)
	}
	expectRun(t, log, ran, "kube-apiserver", 30*time.Second, command...)
}

func TestWaitEtcdRunsItsCommandOnceTheQuorumAnswersItsCertificateAlsoInAFullEtcd(t *testing.T) {
	served, foreign := testetcd.NewTLS(t), testetcd.NewTLS(t)
	cfg := testetcd.Config{TLS: served, QuotaBackendBytes: 2 << 20}
	cluster := testetcd.StartCluster(t, 2, func(_ int, c *testetcd.Config) { *c = cfg })
	signed, err := served.Client()
	if err != nil {
		t.Fatal(err)
	}
	etcd, err := clientv3.New(clientv3.Config{Endpoints: []string{cluster.Members[0].ClientURL}, TLS: signed})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = etcd.Close() }()
	for err == nil {
		_, err = etcd.Put(t.Context(), "/filler", strings.Repeat("x", 256<<10))
	}
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("the etcd does not come to its quota: %v", err)
	}
	cluster.Members[1].Stop()
	dir := t.TempDir()
	mounted := testetcd.TLS{CACert: filepath.Join(dir, "ca.crt"), Cert: filepath.Join(dir, "tls.crt"), Key: filepath.Join(dir, "tls.key")}
	mount := func(files *testetcd.TLS) {
		for from, to := range map[string]string{files.CACert: mounted.CACert, files.Cert: mounted.Cert, files.Key: mounted.Key} {
			data, err := os.ReadFile(from)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(to, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	mount(foreign)
	bring(t, dir, "")
	command := []string{"sh", "--etcd-cafile=" + mounted.CACert, "--etcd-certfile=" + mounted.Cert, "--etcd-keyfile=" + mounted.Key, "--etcd-servers=" + cluster.Members[0].ClientURL, "--v=2"}
	log, ran := waiting(t, append([]string{"wait-etcd"}, command...)...)
	eventually(t, "the CA that the wait does not know", func() bool { return strings.Contains(log.String(), "unknown authority") })
	mount(served)
	select {
	case got := <-ran:
		t.Fatalf("wait-etcd ran %q without a quorum: %s", got, log.String())
	case <-time.After(10 * time.Second):
	}
	cluster.Members[1].Restart(cfg)
	expectRun(t, log, ran, "etcd", 30*time.Second, command...)
}

func bring(t *testing.T, dir, at string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, volumewatch.TimeFile), []byte(at), 0o600); err != nil {
		t.Fatal(err)
	}
}

func anyCA(t *testing.T) []byte {
	t.Helper()
	ca, err := certs.NewCA("etcd", time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	return pem
}

func TestWaitEtcdRunsItsCommandWithTheBundlesThatItsPodAsksForOrLaterOnes(t *testing.T) {
	const etcdAsked, clientAsked = "2026-12-29T11:00:00Z", "2026-12-30T09:00:00Z"
	t.Setenv(volumewatch.TimesEnv, "client-ca-file="+clientAsked+",etcd-cafile="+etcdAsked+",keys-dir=2028-01-01T00:00:00Z")
	etcd := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer etcd.Close()
	for name, c := range map[string]struct{ client, etcd, waits string }{
		"an older etcd CA":     {clientAsked, "2026-12-29T10:59:59Z", "the kubelet has yet to bring the --etcd-cafile of 2026-12-29T11:00:00Z, and the one here is of 2026-12-29T10:59:59Z"},
		"an older client CA":   {"2026-12-30T08:59:59Z", etcdAsked, "the kubelet has yet to bring the --client-ca-file of 2026-12-30T09:00:00Z, and the one here is of 2026-12-30T08:59:59Z"},
		"no time beside a CA":  {"", etcdAsked, "restart-time: no such file or directory"},
		"the ones asked for":   {clientAsked, etcdAsked, ""},
		"later ones than that": {"2027-01-01T00:00:00Z", "2027-01-01T00:00:00Z", ""},
	} {
		t.Run(name, func(t *testing.T) {
			dir := writeDir(t, map[string][]byte{"ca.crt": anyCA(t), volumewatch.TimeFile: []byte(c.etcd)})
			clients := writeDir(t, map[string][]byte{"ca.crt": anyCA(t)})
			if c.client != "" {
				bring(t, clients, c.client)
			}
			command := []string{"sh", "--client-ca-file=" + filepath.Join(clients, "ca.crt"), "--etcd-cafile=" + filepath.Join(dir, "ca.crt"), "--etcd-servers=" + etcd.URL}
			log, ran := waiting(t, append([]string{"wait-etcd"}, command...)...)
			if c.waits != "" {
				eventually(t, "the time that the wait goes by", func() bool { return strings.Contains(log.String(), c.waits) })
				select {
				case got := <-ran:
					t.Fatalf("wait-etcd ran %q with an older CA: %s", got, log.String())
				case <-time.After(2 * time.Second):
				}
				bring(t, dir, etcdAsked)
				bring(t, clients, clientAsked)
			}
			expectRun(t, log, ran, "etcd", 20*time.Second, command...)
		})
	}
}

func TestWaitSecretsEndsOnceTheKubeletHasBroughtTheBundleThatItsPodAsksFor(t *testing.T) {
	const asked = "2026-12-29T11:00:00Z"
	t.Setenv(volumewatch.TimesEnv, "root-ca-file="+asked)
	dir := writeDir(t, map[string][]byte{"ca.crt": anyCA(t), volumewatch.TimeFile: []byte("2026-12-29T10:59:59Z")})
	log, ended := &syncBuffer{}, make(chan int, 1)
	go func() { ended <- run([]string{"wait-secrets", "--root-ca-file=" + filepath.Join(dir, "ca.crt")}, log) }()
	select {
	case code := <-ended:
		t.Fatalf("wait-secrets ended with %d beside an older bundle: %s", code, log.String())
	case <-time.After(2 * time.Second):
	}
	if want := "the kubelet has yet to bring the --root-ca-file of 2026-12-29T11:00:00Z, and the one here is of 2026-12-29T10:59:59Z"; !strings.Contains(log.String(), want) {
		t.Errorf("wait-secrets logs %s, want %s in it", log.String(), want)
	}
	bring(t, dir, asked)
	select {
	case code := <-ended:
		if code != 0 {
			t.Errorf("wait-secrets ended with %d: %s", code, log.String())
		}
	case <-time.After(20 * time.Second):
		t.Errorf("wait-secrets has not ended 20s after the bundle came: %s", log.String())
	}
}

func TestWaitSecretsThatIsToldToEndLetsNothingStart(t *testing.T) {
	t.Setenv(volumewatch.TimesEnv, "root-ca-file=2026-12-29T11:00:00Z")
	dir := writeDir(t, map[string][]byte{"ca.crt": anyCA(t), volumewatch.TimeFile: []byte("2026-12-29T10:59:59Z")})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if code := waitSecrets(ctx, []string{"--root-ca-file=" + filepath.Join(dir, "ca.crt")}, slog.New(slog.DiscardHandler)); code == 0 {
		t.Error("wait-secrets ended with 0 beside an older bundle, after which the kubelet starts the controller manager")
	}
}

func runsNothing(t *testing.T) {
	t.Helper()
	execute = func(path string, _, _ []string) error {
		t.Errorf("a wait ran %s without an answer", path)
		return nil
	}
	t.Cleanup(func() { execute = syscall.Exec })
}

func TestEachWaitDialsForHoursAndRunsNothingOnceItIsTold(t *testing.T) {
	previous := waitDialer.ControlContext
	var dials atomic.Int32
	waitDialer.ControlContext = func(ctx context.Context, _, _ string, _ syscall.RawConn) error {
		dials.Add(1)
		<-ctx.Done()
		return ctx.Err()
	}
	t.Cleanup(func() { waitDialer.ControlContext = previous })
	runsNothing(t)
	kubeconfig, err := certs.Kubeconfig("default", "http://127.0.0.1:1", "kube-scheduler", nil, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	dir := writeDir(t, map[string][]byte{"kubeconfig": kubeconfig, "ca.crt": anyCA(t), "tls.crt": nil, "tls.key": nil, volumewatch.TimeFile: nil})
	for name, c := range map[string]struct {
		awaited string
		args    []string
	}{
		"wait":      {"kube-apiserver", []string{"--kubeconfig=" + filepath.Join(dir, "kubeconfig"), "--", "sh"}},
		"wait-etcd": {"etcd", []string{"sh", "--etcd-cafile=" + filepath.Join(dir, "ca.crt"), "--etcd-servers=http://127.0.0.1:1"}},
	} {
		dials.Store(0)
		synctest.Test(t, func(t *testing.T) {
			told := 3*time.Hour + time.Second
			ctx, cancel := context.WithTimeout(t.Context(), told)
			defer cancel()
			start := time.Now()
			var stderr strings.Builder
			code := waits[name](ctx, c.args, &stderr)
			if took := time.Since(start); code != 0 || took != told {
				t.Errorf("%s exited %d after %s, want 0 at once when it is told after %s", name, code, took, told)
			}
			if got, want := dials.Load(), int32(told/(4500*time.Millisecond))+1; got != want {
				t.Errorf("%s dialed %d times, want %d: a dial that never connects ends after 4s, and the next follows half a second later", name, got, want)
			}
			if got := strings.Count(stderr.String(), `"msg":"waiting","for":"`+c.awaited+`"`); got == 0 || got > 20 {
				t.Errorf("%s logged %d times in three hours that it waits for %s, want once at least and 20 times at most: %.300s", name, got, c.awaited, stderr.String())
			}
		})
	}
}

func TestATryThatNobodyAnswersEndsAfterTwentySeconds(t *testing.T) {
	runsNothing(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		becomeWhenReady(ctx, []string{"sh"}, "kube-apiserver", slog.New(slog.DiscardHandler), func(try context.Context) error {
			<-try.Done()
			cancel()
			return try.Err()
		})
		if took := time.Since(start); took != 20*time.Second {
			t.Errorf("the try ended after %s, want 20s", took)
		}
	})
}

func TestATryLeavesNoConnectionOpen(t *testing.T) {
	closed := make(chan struct{}, 1)
	server := httptest.NewUnstartedServer(http.NotFoundHandler())
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	server.Start()
	defer server.Close()
	if err := ask(t.Context(), &rest.Config{Host: server.URL}); err == nil {
		t.Error("a 404 is no error")
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Error("a try has ended for five seconds, and its connection is open still: hours of tries would use up the descriptors")
	}
}

func TestAWaitWithoutAKubeconfigThatLoadsOrAProgramToBecomeExitsOneAtOnce(t *testing.T) {
	for _, args := range [][]string{
		{"wait", "--kubeconfig=" + filepath.Join(t.TempDir(), "missing"), "--", "sh"},
		{"wait-etcd", "no-such-program", "--etcd-servers=http://127.0.0.1:1"},
	} {
		var stderr strings.Builder
		if code := run(args, &stderr); code != exitFailed {
			t.Errorf("%s exited %d, want %d; %s", args[0], code, exitFailed, stderr.String())
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func helper(t *testing.T, terminationLog string, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), terminationLogEnv+"="+terminationLog)
	return cmd
}

func emptyFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "termination-log")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func exitOf(t *testing.T, err error) int {
	t.Helper()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit):
		return exit.ExitCode()
	}
	t.Fatal(err)
	return -1
}

func TestAuditCopiesUntilSIGTERMThenToTheEndOfEveryFileAndWritesNothingOnStderr(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "position.json.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	logger := &lumberjack.Logger{Filename: filepath.Join(dir, "audit.log"), MaxSize: 100, MaxBackups: 4}
	defer func() { _ = logger.Close() }()
	var events strings.Builder
	write := func(line string) {
		if _, err := logger.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
		events.WriteString(line)
	}
	event := func(id string) string {
		return `{"kind":"Event","apiVersion":"audit.k8s.io/v1","auditID":"` + id + `","stageTimestamp":"` + time.Now().UTC().Format(time.RFC3339Nano) + `"}` + "\n"
	}
	write(event("1"))

	cmd := helper(t, "", "audit", "--file="+filepath.Join(dir, "audit.log"), "--position="+filepath.Join(dir, "position.json"))
	var stdout, stderr syncBuffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	gap := regexp.MustCompile(`^\{"kind":"AuditGap","apiVersion":"lodia\.io/v1alpha1","reason":"NoPosition",[^\n]*\}\n`)
	copied := func() string { return gap.ReplaceAllString(stdout.String(), "") }
	eventually(t, "the first event", func() bool { return gap.MatchString(stdout.String()) && copied() == events.String() })

	write(event("2"))
	time.Sleep(2 * time.Millisecond)
	if err := logger.Rotate(); err != nil {
		t.Fatal(err)
	}
	write(event("3"))
	eventually(t, "the events across a rotation", func() bool { return copied() == events.String() })
	write(event("4"))
	if _, err := logger.Write([]byte(`{"kind":"Event","apiVersion":"audit.k8s.io/v1","auditID":"cut`)); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("exited with %v on SIGTERM", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("did not exit on SIGTERM")
	}
	cut := regexp.MustCompile(`\{"kind":"AuditGap","apiVersion":"lodia\.io/v1alpha1","reason":"CutLine",[^\n]*\}\n$`)
	if got := copied(); !cut.MatchString(got) || cut.ReplaceAllString(got, "") != events.String() {
		t.Errorf("stdout %q, want the events %q and a gap record for the cut line", got, events.String())
	}
	if stderr.String() != "" {
		t.Errorf("stderr %q, want nothing", stderr.String())
	}
}

func TestAuditWritesAPanicToItsTerminationFileAndNothingOnStderr(t *testing.T) {
	path := emptyFile(t)
	cmd := helper(t, path, "panic")
	var stderr syncBuffer
	cmd.Stderr = &stderr
	if code := exitOf(t, cmd.Run()); code != 2 {
		t.Errorf("exit %d, want Go's 2 for a panic", code)
	}
	if stderr.String() != "" {
		t.Errorf("stderr %q, want nothing", stderr.String())
	}
	if got, err := os.ReadFile(path); err != nil || !strings.HasPrefix(string(got), "panic: forced") {
		t.Errorf("the termination file holds %q, %v; want the panic", got, err)
	}
}

func TestAuditWritesTheErrorItExitsOnToItsTerminationFile(t *testing.T) {
	t.Run("its flags", func(t *testing.T) {
		path := emptyFile(t)
		cmd := helper(t, path, "audit")
		var stderr syncBuffer
		cmd.Stderr = &stderr
		if code := exitOf(t, cmd.Run()); code != exitUsage {
			t.Errorf("exit %d, want %d", code, exitUsage)
		}
		if stderr.String() != "" {
			t.Errorf("stderr %q, want nothing", stderr.String())
		}
		if got, err := os.ReadFile(path); err != nil || !strings.Contains(string(got), "--file and --position are required") {
			t.Errorf("the termination file holds %q, %v; want the flags' error", got, err)
		}
	})
	t.Run("a write to its stdout", func(t *testing.T) {
		path := emptyFile(t)
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "audit.log"), []byte(`{"kind":"Event"}`+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		readOnly, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = readOnly.Close() }()
		cmd := helper(t, path, "audit", "--file="+filepath.Join(dir, "audit.log"), "--position="+filepath.Join(dir, "position.json"))
		var stderr syncBuffer
		cmd.Stdout, cmd.Stderr = readOnly, &stderr
		if code := exitOf(t, cmd.Run()); code != exitFailed {
			t.Errorf("exit %d, want %d", code, exitFailed)
		}
		if stderr.String() != "" {
			t.Errorf("stderr %q, want nothing", stderr.String())
		}
		if got, err := os.ReadFile(path); err != nil || !strings.Contains(string(got), `"msg":"stopped"`) || !strings.Contains(string(got), "bad file descriptor") {
			t.Errorf("the termination file holds %q, %v; want the write's error", got, err)
		}
	})
}

func TestAuditPointsItsStderrAtItsTerminationFileFromMain(t *testing.T) {
	path := emptyFile(t)
	binary := filepath.Join(t.TempDir(), "lodia-exec")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "-ldflags=-X=main.terminationLog="+path, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, output)
	}
	cmd := exec.CommandContext(t.Context(), binary, "audit")
	var stderr syncBuffer
	cmd.Stderr = &stderr
	if code := exitOf(t, cmd.Run()); code != exitUsage {
		t.Errorf("exit %d, want %d", code, exitUsage)
	}
	if stderr.String() != "" {
		t.Errorf("stderr %q, want nothing", stderr.String())
	}
	if got, err := os.ReadFile(path); err != nil || !strings.Contains(string(got), "--file and --position are required") {
		t.Errorf("the termination file holds %q, %v; want the flags' error", got, err)
	}
}

func TestAuditWithoutATerminationFileGoesOnCopying(t *testing.T) {
	dir := t.TempDir()
	logger := &lumberjack.Logger{Filename: filepath.Join(dir, "audit.log"), MaxSize: 100, MaxBackups: 4}
	defer func() { _ = logger.Close() }()
	event := `{"kind":"Event","apiVersion":"audit.k8s.io/v1","auditID":"1"}` + "\n"
	cmd := command(t, "audit", "--file="+filepath.Join(dir, "audit.log"), "--position="+filepath.Join(dir, "position.json"))
	var stdout, stderr syncBuffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	eventually(t, "the copier's first position", func() bool {
		if _, err := logger.Write([]byte(event)); err != nil {
			t.Fatal(err)
		}
		_, err := os.Stat(filepath.Join(dir, "position.json"))
		return err == nil
	})
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("exited with %v on SIGTERM", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("did not exit on SIGTERM")
	}
	if !strings.Contains(stdout.String(), event) || stderr.String() != "" {
		t.Errorf("stdout %q and stderr %q, want the events and nothing", stdout.String(), stderr.String())
	}
}
