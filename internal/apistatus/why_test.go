// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package apistatus_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/certs"
)

func listen(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()
	return l.Addr().String()
}

func unanswered(t *testing.T, url string, roots *x509.CertPool) error {
	t.Helper()
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	if strings.HasPrefix(url, "https://") {
		cancel()
		transport.TLSHandshakeTimeout = 200 * time.Millisecond
		ctx, cancel = context.WithTimeout(t.Context(), 10*time.Second)
	}
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := (&http.Client{Transport: transport}).Do(request)
	if err == nil {
		_ = response.Body.Close()
		t.Fatalf("GET %s was answered with %d", url, response.StatusCode)
	}
	return err
}

func trusting(roots ...*x509.Certificate) *x509.CertPool {
	pool := x509.NewCertPool()
	for _, root := range roots {
		pool.AddCert(root)
	}
	return pool
}

func TestWhyNamesInAFewWordsWhatStoppedARequestThatGotNoAnswer(t *testing.T) {
	quiet := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	expired := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	ca, err := certs.NewCA("old", expired.Add(-time.Hour), 10*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue(certs.Profile{CommonName: "old", Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}, expired.Add(-time.Hour), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	plain, secure, outdated := httptest.NewUnstartedServer(quiet), httptest.NewUnstartedServer(quiet), httptest.NewUnstartedServer(quiet)
	outdated.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.Cert.Raw}, PrivateKey: leaf.Key}}}
	for server, start := range map[*httptest.Server]func(){plain: plain.Start, secure: secure.StartTLS, outdated: outdated.StartTLS} {
		server.Config.ErrorLog = log.New(io.Discard, "", 0)
		start()
		t.Cleanup(server.Close)
	}
	silent := listen(t, func(conn net.Conn) { t.Cleanup(func() { _ = conn.Close() }) })
	closing := listen(t, func(conn net.Conn) { _ = conn.Close() })
	nobody, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := nobody.Close(); err != nil {
		t.Fatal(err)
	}
	get := func(op, network string, err error) error {
		return &url.Error{Op: "Get", URL: "https://prod.example.test:6443/readyz", Err: &net.OpError{Op: op, Net: network, Err: err}}
	}
	refused := unanswered(t, "https://"+nobody.Addr().String(), nil)
	for _, row := range []struct {
		name string
		err  error
		want string
	}{
		{"nobody listens", refused, "connection refused"},
		{"a name that nobody has", get("dial", "tcp", &net.DNSError{Err: "no such host", Name: "prod.example.test", Server: "10.96.0.10:53", IsNotFound: true}), "no such host"},
		{"a DNS server that does not answer", get("dial", "tcp", &net.DNSError{Err: "read udp 10.244.0.5:41234->10.96.0.10:53: i/o timeout", Name: "prod.example.test", Server: "10.96.0.10:53", IsTimeout: true, IsTemporary: true}), "the lookup of its name timed out"},
		{"a handshake that does not end", unanswered(t, "https://"+silent, nil), "timed out"},
		{"an answer that does not come", unanswered(t, "http://"+silent, nil), "timed out"},
		{"a connection closed", unanswered(t, "https://"+closing, nil), "the connection was closed"},
		{"plain HTTP", unanswered(t, strings.Replace(plain.URL, "http://", "https://", 1), nil), "it does not speak TLS"},
		{"another CA's certificate", unanswered(t, secure.URL, trusting()), "its certificate does not verify: certificate signed by unknown authority"},
		{"an expired certificate", unanswered(t, outdated.URL, trusting(ca.Cert)), "its certificate does not verify: certificate has expired or is not yet valid: current time is after " + expired.Format(time.RFC3339)},
		{"a server that wants a certificate", get("remote error", "", errors.New("tls: certificate required")), "remote error: tls: certificate required"},
		{"the step before it", fmt.Errorf("connect to StatefulSet dev-etcd: %w", refused), "connect to StatefulSet dev-etcd: connection refused"},
		{"a deadline alone", fmt.Errorf("list the etcd's members: %w", context.DeadlineExceeded), "list the etcd's members: timed out"},
		{"an error of Lodia's own", errors.New("the response is not JSON"), "the response is not JSON"},
		{"two of them", fmt.Errorf("write: %w", errors.Join(fmt.Errorf("apply Secret a: %w", refused), fmt.Errorf("apply Secret b: %w", context.DeadlineExceeded))), "write: apply Secret a: connection refused; apply Secret b: timed out"},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := apistatus.Why(row.err); got != row.want {
				t.Errorf("Why(%v) = %q, want %q", row.err, got, row.want)
			}
			if got := apistatus.Failure(row.err); got != row.want {
				t.Errorf("Failure(%v) = %q, want %q", row.err, got, row.want)
			}
		})
	}
}

func TestWhyIsAnAnswerInItsOwnWordsAndFailureTheStepBeforeItToo(t *testing.T) {
	quota := apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "dev-ca", errors.New("exceeded quota: small"))
	for _, row := range []struct {
		name      string
		err       error
		why, step string
	}{
		{"a quota", fmt.Errorf("apply Secret dev-ca: %w", quota), `secrets "dev-ca" is forbidden: exceeded quota: small`, "apply Secret dev-ca: "},
		{"a webhook's words on two lines", fmt.Errorf("apply StatefulSet dev-etcd: %w", denialAs(http.StatusForbidden, "probe.lodia.io", "no\n\tStatefulSet here")), `admission webhook "probe.lodia.io" denied the request: no StatefulSet here`, "apply StatefulSet dev-etcd: "},
		{"no wraps", quota, `secrets "dev-ca" is forbidden: exceeded quota: small`, ""},
		{"one alone among those joined", errors.Join(nil, fmt.Errorf("apply Secret dev-ca: %w", quota)), `secrets "dev-ca" is forbidden: exceeded quota: small`, "apply Secret dev-ca: "},
		{"no words", fmt.Errorf("read Lease a: %w", &apierrors.StatusError{ErrStatus: metav1.Status{Code: http.StatusBadGateway, Message: "\n\u200b\x1b"}}), "HTTP status 502", "read Lease a: "},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := apistatus.Why(row.err); got != row.why {
				t.Errorf("Why(%v) = %q, want %q", row.err, got, row.why)
			}
			if got, want := apistatus.Failure(row.err), row.step+row.why; got != want {
				t.Errorf("Failure(%v) = %q, want %q", row.err, got, want)
			}
		})
	}
}

func TestALineOfOthersIsOneOf512CharactersWithoutTimesPortsAndTheSecretsOfAURL(t *testing.T) {
	for _, row := range []struct{ name, text, want string }{
		{"on two lines", " a\r\n\tb\u2028c ", "a b c"},
		{"with a colour and a turn of the text's direction", "a\x1b[31mb\u202ec", "a [31mb c"},
		{"at the bound", strings.Repeat("я", 512), strings.Repeat("я", 512)},
		{"past the bound", strings.Repeat("я", 513), strings.Repeat("я", 511) + "…"},
		{"with the time that x509 read", "x509: certificate has expired or is not yet valid: current time 2026-12-26T10:00:00Z is after 2026-12-25T00:00:00Z", "x509: certificate has expired or is not yet valid: current time is after 2026-12-25T00:00:00Z"},
		{"with the port that asked", "read tcp 10.244.0.5:52344->10.96.12.3:443: read: connection reset by peer", "read tcp 10.96.12.3:443: read: connection reset by peer"},
		{"with the port that asked over IPv6", "read udp [fd00::5]:41234->[fd00::a]:53: i/o timeout", "read udp [fd00::a]:53: i/o timeout"},
		{"with a presigned URL", `failed to do request: Get "https://blobs.example.test/sha256/data?X-Amz-Signature=abc&X-Amz-Security-Token=def": dial tcp 10.0.0.1:443: i/o timeout`, `failed to do request: Get "https://blobs.example.test/sha256/data": dial tcp 10.0.0.1:443: i/o timeout`},
		{"with a presigned URL in quoted text", `desc = "Get \"https://blobs.example.test/data?sig=a%2Fb\": EOF"`, `desc = "Get \"https://blobs.example.test/data\": EOF"`},
		{"with a presigned URL in JSON", `{"error":"Get \"https://blobs.example.test/data?expires=60\u0026sig=abc\": EOF"}`, `{"error":"Get \"https://blobs.example.test/data\": EOF"}`},
		{"with a presigned URL in JSON in JSON", `{"log":"{\"error\":\"https://blobs.example.test/data?expires=60\\u0026sig=abc\"}"}`, `{"log":"{\"error\":\"https://blobs.example.test/data\"}"}`},
		{"with a presigned URL of an upper-case scheme", `Get "HTTPS://blobs.example.test/data?sig=abc": EOF`, `Get "HTTPS://blobs.example.test/data": EOF`},
		{"with a presigned URL whose path has an apostrophe", `Get "https://blobs.example.test/prod's/data?sig=abc'd": EOF`, `Get "https://blobs.example.test/prod's/data": EOF`},
		{"with a password in a URL", `Get "https://puller:hunter2@registry.example.test/v2/": EOF`, `Get "https://registry.example.test/v2/": EOF`},
		{"with a name that is no URL's", "docker.io/library/etcd@sha256:0123?", "docker.io/library/etcd@sha256:0123?"},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := apistatus.Line(row.text)
			if got != row.want {
				t.Errorf("Line(%q) = %q, want %q", row.text, got, row.want)
			}
			if again := apistatus.Line(got); again != got {
				t.Errorf("the line of a line is %q, want %q", again, got)
			}
		})
	}
}

func TestObjectsRefusedAlikeShareAMessageAndThosePastThreeAnswersAreCounted(t *testing.T) {
	for _, row := range []struct {
		name string
		all  []apistatus.Refusal
		want []string
	}{
		{"none", nil, nil},
		{"two answers", []apistatus.Refusal{{"Service a", "no"}, {"ConfigMap b", "never"}, {"Service c", "no"}}, []string{"no Service a, Service c: no", "no ConfigMap b: never"}},
		{"five answers", []apistatus.Refusal{{"a", "1"}, {"b", "2"}, {"c", "3"}, {"d", "4"}, {"e", "5"}, {"f", "4"}, {"g", "2"}}, []string{"no a: 1", "no b, g: 2", "no c: 3", "and 3 more"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := apistatus.Refusals("no ", row.all); !slices.Equal(got, row.want) {
				t.Errorf("the messages are %q, want %q", got, row.want)
			}
		})
	}
}

func TestTheErrorOfAWriteOfASecretKeepsWhoRefusedItAndNotWhatTheySaid(t *testing.T) {
	const said = "tls.key is LS0tLS1CRUdJTg"
	secrets := schema.GroupResource{Resource: "secrets"}
	called := apierrors.NewInternalError(errors.New(`failed calling webhook "probe.lodia.io": failed to call webhook: an error on the server ("` + said + `") has prevented the request from succeeding`))
	for _, row := range []struct {
		name string
		err  error
		want string
	}{
		{"a webhook", denialAs(http.StatusForbidden, "probe.lodia.io", said), `admission webhook "probe.lodia.io" denied the request`},
		{"a webhook, wrapped", fmt.Errorf("apply: %w", denialAs(http.StatusForbidden, "probe.lodia.io", said)), `admission webhook "probe.lodia.io" denied the request`},
		{"a webhook that failed", called, `Internal error occurred: failed calling webhook "probe.lodia.io"`},
		{"a policy", apierrors.NewForbidden(secrets, "dev-ca", errors.New("ValidatingAdmissionPolicy 'keys' with binding 'all' denied request: "+said)), `secrets "dev-ca" is forbidden: ValidatingAdmissionPolicy 'keys' with binding 'all' denied request`},
		{"a quota", apierrors.NewForbidden(secrets, "dev-ca", errors.New("exceeded quota: small")), `secrets "dev-ca" is forbidden: exceeded quota: small`},
		{"no answer", context.DeadlineExceeded, "context deadline exceeded"},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := apistatus.OfSecret(row.err)
			if got.Error() != row.want {
				t.Errorf("OfSecret(%v) = %q, want %q", row.err, got, row.want)
			}
			if apistatus.Refused(got) != apistatus.Refused(row.err) {
				t.Errorf("Refused is %t of the error and %t of what is left of it", apistatus.Refused(row.err), apistatus.Refused(got))
			}
		})
	}
	if apistatus.OfSecret(nil) != nil {
		t.Error("a write that went through has an error")
	}
}
