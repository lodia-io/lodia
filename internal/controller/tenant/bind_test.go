// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

func TestATenantThatNeverCompletesTLSEndsTheBindWithinTenSecondsAndKeepsTheStatusWritable(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var held []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			held = append(held, conn)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		for _, conn := range held {
			_ = conn.Close()
		}
	})
	r, cp, request := bindingOf(t, "tenant-bind-silent")
	r.Dial = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, listener.Addr().String())
	}
	start := time.Now()
	_, err = r.Reconcile(t.Context(), request)
	elapsed := time.Since(start)
	lab(t.Name(), elapsed)
	if err == nil {
		t.Fatal("a pass whose tenant answered nothing succeeded")
	}
	if elapsed < 9*time.Second || elapsed > 12*time.Second {
		t.Errorf("the pass took %s, want the 10 s of a handshake", elapsed)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding)
}

type sent struct {
	method, path, manager, force, identity string
}

type tenantStandIn struct {
	open     atomic.Int32
	mu       sync.Mutex
	requests []sent
	shown    map[string][]*x509.Certificate
	held     []net.Conn
	dial     func(ctx context.Context, network, address string) (net.Conn, error)
}

type holdsTheFirst struct {
	net.Listener
	stand *tenantStandIn
	first atomic.Bool
}

func (l *holdsTheFirst) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if l.first.CompareAndSwap(false, true) {
		l.stand.mu.Lock()
		l.stand.held = append(l.stand.held, conn)
		l.stand.mu.Unlock()
		return l.Accept()
	}
	return conn, nil
}

const forbidden = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"forbidden"}`

func standingInForTheTenant(t *testing.T, cp *lodiav1alpha1.ControlPlane, holdFirstHandshake bool, handler func(n int, w http.ResponseWriter, r *http.Request)) *tenantStandIn {
	t.Helper()
	serving := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-apiserver-serving")
	pair, err := tls.X509KeyPair(serving.Data[lodiav1alpha1.TLSCertKey], serving.Data[lodiav1alpha1.TLSPrivateKeyKey])
	if err != nil {
		t.Fatal(err)
	}
	stand := &tenantStandIn{shown: map[string][]*x509.Certificate{}}
	var count atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		identity := ""
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			identity = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		stand.mu.Lock()
		if identity != "" {
			stand.shown[identity] = r.TLS.PeerCertificates
		}
		stand.requests = append(stand.requests, sent{r.Method, r.URL.Path, r.URL.Query().Get("fieldManager"), r.URL.Query().Get("force"), identity})
		stand.mu.Unlock()
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		handler(int(count.Add(1)), w, r)
	}))
	if holdFirstHandshake {
		server.Listener = &holdsTheFirst{Listener: server.Listener, stand: stand}
	}
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			stand.open.Add(1)
		case http.StateClosed, http.StateHijacked:
			stand.open.Add(-1)
		default:
		}
	}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12, ClientAuth: tls.RequestClientCert}
	server.StartTLS()
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
		stand.mu.Lock()
		defer stand.mu.Unlock()
		for _, conn := range stand.held {
			_ = conn.Close()
		}
	})
	address := server.Listener.Addr().String()
	stand.dial = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	return stand
}

func bindingOf(t *testing.T, namespace string) (*tenant.Reconciler, *lodiav1alpha1.ControlPlane, ctrl.Request) {
	t.Helper()
	cp := controlPlane(t, namespace)
	publish(t, cp)
	writeCertificates(t, issuer(), cp)
	pause(t, cp)
	setAPIServerReady(t, cp)
	return runningOperator(), cp, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}
}

func TestAHandshakeHeldPastItsTimeoutGivesItsPlaceBackAndTheNextPassDialsAfterwards(t *testing.T) {
	t.Parallel()
	r, cp, request := bindingOf(t, "tenant-bind-handshake")
	answering := &answeringTenant{failing: map[string]int{}}
	first := make(chan time.Time, 1)
	r.Dial = standingInForTheTenant(t, cp, true, func(n int, w http.ResponseWriter, req *http.Request) {
		if n == 1 {
			first <- time.Now()
		}
		answering.ServeHTTP(w, req)
	}).dial
	start := time.Now()
	if _, err := r.Reconcile(t.Context(), request); err == nil {
		t.Fatal("a pass whose tenant held its handshake succeeded")
	}
	lab(t.Name(), time.Since(start))
	if elapsed := time.Since(start); elapsed < 9*time.Second || elapsed > 12*time.Second {
		t.Errorf("the pass took %s, want the 10 s of a handshake", elapsed)
	}
	start = time.Now()
	if err := passWith(t, r, cp); err != nil {
		t.Fatalf("the pass behind a handshake that ended at its timeout: %v", err)
	}
	select {
	case at := <-first:
		if waited := at.Sub(start); waited > 5*time.Second {
			t.Errorf("the first request of the pass behind it came after %s, want a dial of its own as soon as the handshake's place is given back", waited)
		}
	default:
		t.Error("the pass behind it sent the tenant no request")
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
}

func TestTheBindThroughTheBootstrapEndsWithinTwentySeconds(t *testing.T) {
	t.Parallel()
	r, cp, request := bindingOf(t, "tenant-bind-bootstrap-silent")
	r.Dial = standingInForTheTenant(t, cp, false, func(n int, w http.ResponseWriter, req *http.Request) {
		if n > 1 {
			<-req.Context().Done()
			return
		}
		select {
		case <-time.After(9 * time.Second):
		case <-req.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(forbidden))
	}).dial
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	start := time.Now()
	_, err := r.Reconcile(ctx, request)
	elapsed := time.Since(start)
	lab(t.Name(), elapsed)
	if err == nil {
		t.Fatal("a pass whose tenant forbids lodia:operator and then answers nothing succeeded")
	}
	if elapsed < 19*time.Second || elapsed > 22*time.Second {
		t.Errorf("the pass took %s, want the 9 s of lodia:operator's answer and the 10 s of the bootstrap's first look", elapsed)
	}
	if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonRefused || !strings.HasPrefix(c.Message, "ClusterRoleBinding lodia:operator is refused by the tenant's API server") {
		t.Errorf("AccessReady is %+v, want False Refused naming lodia:operator's refusal", c)
	}
}

func TestTheBindThroughTheBootstrapAppliesAsLodiaTenantForcingAndClosesItsConnection(t *testing.T) {
	t.Parallel()
	r, cp, request := bindingOf(t, "tenant-bind-bootstrap")
	before, err := certs.NewCA("client-ca@1", time.Now().Add(-time.Hour), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pair := get(t, k8s, &corev1.Secret{}, cp.Namespace, "dev-cakey-client")
	ca, err := certs.Parse(pair.Data[lodiav1alpha1.TLSCertKey], pair.Data[lodiav1alpha1.TLSPrivateKeyKey])
	if err != nil {
		t.Fatal(err)
	}
	link, err := before.Certify(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	if pair.Data["links.crt"], err = certs.CertPEM(link); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Update(t.Context(), pair); err != nil {
		t.Fatal(err)
	}
	answering := &answeringTenant{failing: map[string]int{}}
	stand := standingInForTheTenant(t, cp, false, func(n int, w http.ResponseWriter, req *http.Request) {
		if n == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(forbidden))
			return
		}
		answering.ServeHTTP(w, req)
	})
	r.Dial = stand.dial
	if _, err := r.Reconcile(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	expectNow(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	stand.mu.Lock()
	requests, shown := slices.Clone(stand.requests), stand.shown["lodia:bootstrap"]
	stand.mu.Unlock()
	if len(shown) == 0 || certs.Verify(shown[0], before.Cert, time.Now(), shown[1:]...) != nil {
		t.Errorf("a tenant that trusts only the client CA before a rotation refuses the bootstrap certificate, which came with %d links", len(shown)-1)
	}
	const bindings = "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/"
	look := func(binding, identity string) sent {
		return sent{http.MethodGet, bindings + binding, "", "", identity}
	}
	want := []sent{look("lodia:operator", "lodia:operator")}
	for _, binding := range []string{"lodia:operator", "lodia:cluster-admins", "lodia:kubelet-api-admins"} {
		want = append(want, look(binding, "lodia:bootstrap"), sent{http.MethodPatch, bindings + binding, tenant.FieldManager, "true", "lodia:bootstrap"})
	}
	want = append(want, look("lodia:operator", "lodia:operator"))
	if len(requests) < len(want) || !slices.Equal(requests[:len(want)], want) {
		t.Errorf("the tenant got %+v, want %+v first", requests, want)
	}
	if i := slices.IndexFunc(requests[min(len(want), len(requests)):], func(s sent) bool { return s.identity != "lodia:operator" }); i >= 0 {
		t.Errorf("the pass went on with %+v, want lodia:operator alone after the bindings", requests[len(want)+i])
	}
	testenv.Eventually(t, func() error {
		if open := stand.open.Load(); open != 1 {
			return fmt.Errorf("%d connections are open, want lodia:operator's one", open)
		}
		return nil
	})
}
