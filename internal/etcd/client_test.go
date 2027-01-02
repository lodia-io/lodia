// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/testetcd"
	"go.lodia.io/lodia/internal/versions"
)

var atTheProxy = proxyOfTheEnvironment()

func proxyOfTheEnvironment() *atomic.Int32 {
	asked := &atomic.Int32{}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY"} {
		if err := os.Setenv(name, proxy.URL); err != nil {
			panic(err)
		}
	}
	return asked
}

func podAt(ip string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd-0", Namespace: "team-a", UID: "pod-1"}, Status: corev1.PodStatus{PodIP: ip}}
}

func to(url string) func(context.Context, string, string) (net.Conn, error) {
	_, address, _ := strings.Cut(url, "://")
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
}

func signedIn(t *testing.T) (*etcd.Client, *testetcd.TLS) {
	t.Helper()
	in, dir, built := inputs(1), t.TempDir(), fake.NewClientBuilder()
	secrets, err := etcdtest.Certificates(in.ControlPlane, in.Generation)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range secrets {
		built.WithObjects(secret)
		for key, content := range secret.(*corev1.Secret).Data {
			if err := os.WriteFile(filepath.Join(dir, secret.GetName()+"-"+key), content, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	file := func(role contract.EtcdCertificateRole, key string) string {
		return filepath.Join(dir, contract.EtcdCertificateSecretName("dev", role, in.Generation)+"-"+key)
	}
	return &etcd.Client{Secrets: built.Build()}, &testetcd.TLS{
		CACert: file(contract.EtcdCARole, "ca.crt"), Cert: file(contract.EtcdServerRole, "tls.crt"), Key: file(contract.EtcdServerRole, "tls.key"),
	}
}

func TestThePeerURLIsTheOneThatTheRenderAdvertises(t *testing.T) {
	command := rendered(t, inputs(1)).Spec.Template.Spec.Containers[0].Command
	want := "--initial-advertise-peer-urls=" + etcd.PeerURL("team-a", "dev", "$(POD_NAME)")
	if !slices.Contains(command, want) {
		t.Errorf("the command %q has no %s", command, want)
	}
}

func TestAPageCountsOnlyAsAHelpersAnswerForThePodThatWasRead(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		code int
		body string
		want string
	}{
		{"of this pod", http.StatusOK, `{"pod":"pod-1","state":"Runs","understands":1,"later":true}`, ""},
		{"of another pod", http.StatusOK, `{"pod":"pod-2","state":"NoData","understands":1}`, `the page is of the pod with the UID "pod-2", and not of this one`},
		{"of no pod", http.StatusOK, `{"state":"NoData","understands":1}`, "and not of this one"},
		{"of no helper", http.StatusOK, `<html>`, "it is not a helper's page"},
		{"an empty one", http.StatusOK, ``, "it is not a helper's page"},
		{"a refusal", http.StatusServiceUnavailable, `{"pod":"pod-1","state":"NoData","understands":1}`, "HTTP status 503"},
		{"a redirect", http.StatusFound, ``, "HTTP status 302"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/lodia/start" {
					t.Errorf("the page is asked for at %s", r.URL.Path)
				}
				w.Header().Set("Location", "/lodia/start")
				w.WriteHeader(c.code)
				_, _ = w.Write([]byte(c.body))
			}))
			defer server.Close()
			page, err := (&etcd.Client{Dial: to(server.URL)}).Page(t.Context(), podAt("10.244.0.1"))
			switch {
			case c.want == "" && (err != nil || page.State != "Runs"):
				t.Errorf("the page reads %+v, %v", page, err)
			case c.want != "" && (page != nil || err == nil || !strings.Contains(err.Error(), c.want)):
				t.Errorf("the page reads %+v, %v, want the error %q", page, err, c.want)
			}
		})
	}
}

func TestAPodWithoutAnAddressGivesNeitherAPageNorAnAnswer(t *testing.T) {
	members, _ := signedIn(t)
	page, pageErr := members.Page(t.Context(), podAt(""))
	answer, err := members.Ask(t.Context(), "dev", rendered(t, inputs(1)), podAt(""))
	if page != nil || pageErr == nil || answer != nil || err == nil {
		t.Errorf("they are %+v, %v and %+v, %v", page, pageErr, answer, err)
	}
}

func TestAMemberIsDialedPastTheProxyOfTheEnvironment(t *testing.T) {
	t.Parallel()
	const nowhere = "192.0.2.1"
	members, _ := signedIn(t)
	paged, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if page, err := members.Page(paged, podAt(nowhere)); err == nil {
		t.Errorf("an address of nobody gives the page %+v", page)
	}
	asked, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if answer, err := members.Ask(asked, "dev", rendered(t, inputs(1)), podAt(nowhere)); err == nil {
		t.Errorf("an address of nobody answers %+v", answer)
	}
	if times := atTheProxy.Load(); times != 0 {
		t.Errorf("the proxy of the environment was asked %d times", times)
	}
}

func TestAMemberThatRefusesConnectionsIsGivenUpAtOnceWithTheCause(t *testing.T) {
	t.Parallel()
	members, _ := signedIn(t)
	members.Dial = func(context.Context, string, string) (net.Conn, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	}
	began := time.Now()
	answer, err := members.Ask(t.Context(), "dev", rendered(t, inputs(1)), podAt("10.244.0.1"))
	if answer != nil || err == nil || !strings.Contains(err.Error(), "connection refused") || time.Since(began) > 2*time.Second {
		t.Errorf("after %s it answers %+v, %v", time.Since(began), answer, err)
	}
}

type waitsForever struct{ client.Reader }

func (waitsForever) Get(ctx context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestWhatNeverAnswersIsGivenUpWithinTenSeconds(t *testing.T) {
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	for name, ask := range map[string]func(context.Context) error{
		"the helper": func(ctx context.Context) error {
			conn, other := net.Pipe()
			defer func() { _ = other.Close() }()
			_, err := (&etcd.Client{Dial: func(context.Context, string, string) (net.Conn, error) { return conn, nil }}).Page(ctx, pod)
			return err
		},
		"the API server, asked for a Secret": func(ctx context.Context) error {
			_, err := (&etcd.Client{Secrets: waitsForever{}}).Ask(ctx, "dev", set, pod)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				began := time.Now()
				if err := ask(t.Context()); !errors.Is(err, context.DeadlineExceeded) || time.Since(began) > 10*time.Second {
					t.Errorf("after %s it ends with %v", time.Since(began), err)
				}
			})
		})
	}
}

type counted struct {
	net.Conn
	closed func()
}

func (c counted) Close() error {
	c.closed()
	return c.Conn.Close()
}

func TestNoConnectionOutlivesTheQuestionThatItWasMadeFor(t *testing.T) {
	t.Parallel()
	members, files := signedIn(t)
	member := testetcd.Start(t, testetcd.Config{Name: "dev-etcd-0", TLS: files})
	helper := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"pod":"pod-1","state":"Runs","understands":1}`))
	}))
	defer helper.Close()
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	for _, c := range []struct {
		name, url string
		ask       func() error
	}{
		{"the helper", helper.URL, func() error { _, err := members.Page(t.Context(), pod); return err }},
		{"etcd", member.ClientURL, func() error { _, err := members.Ask(t.Context(), "dev", set, pod); return err }},
	} {
		var made, closed atomic.Int32
		members.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := to(c.url)(ctx, network, address)
			if err != nil {
				return nil, err
			}
			made.Add(1)
			return counted{conn, sync.OnceFunc(func() { closed.Add(1) })}, nil
		}
		if err := c.ask(); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(5 * time.Second); made.Load() != closed.Load(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("five seconds after %s has answered %d of %d connections to it are open", c.name, made.Load()-closed.Load(), made.Load())
			}
		}
	}
}

func TestNoDialOutlivesTheQuestionThatItWasMadeFor(t *testing.T) {
	members, _ := signedIn(t)
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	for name, ask := range map[string]func(context.Context) error{
		"the helper": func(ctx context.Context) error { _, err := members.Page(ctx, pod); return err },
		"etcd":       func(ctx context.Context) error { _, err := members.Ask(ctx, "dev", set, pod); return err },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var made, open atomic.Int32
				over := make(chan struct{})
				defer close(over)
				members.Dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
					made.Add(1)
					open.Add(1)
					defer open.Add(-1)
					select {
					case <-ctx.Done():
					case <-over:
					}
					return nil, errors.New("nobody answered")
				}
				err := ask(t.Context())
				synctest.Wait()
				if err == nil || made.Load() == 0 || open.Load() != 0 {
					t.Errorf("of %d dials %d go on after the question has ended with %v", made.Load(), open.Load(), err)
				}
			})
		})
	}
}

func TestAMemberAnswersForItsClusterItsMembersAndItsAlarms(t *testing.T) {
	t.Parallel()
	members, files := signedIn(t)
	member := testetcd.Start(t, testetcd.Config{Name: "dev-etcd-0", TLS: files})
	members.Dial = to(member.ClientURL)
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dialed, err := members.Connect(ctx, "dev", set, pod)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dialed.Close() }()
	status, err := dialed.Status(ctx, dialed.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	id := etcdpage.ID(status.Header.GetMemberId())
	for _, alarms := range [][]etcd.Alarm{nil, {{Member: id, Type: "CORRUPT"}, {Member: 7, Type: "NOSPACE"}, {Member: id, Type: "NOSPACE"}}} {
		for _, alarm := range alarms {
			request := &etcdserverpb.AlarmRequest{Action: etcdserverpb.AlarmRequest_ACTIVATE, MemberID: uint64(alarm.Member), Alarm: etcdserverpb.AlarmType(etcdserverpb.AlarmType_value[alarm.Type])}
			if _, err := etcdserverpb.NewMaintenanceClient(dialed.ActiveConnection()).Alarm(ctx, request); err != nil {
				t.Fatal(err)
			}
		}
		answer, err := members.Ask(ctx, "dev", set, pod)
		if err != nil {
			t.Fatal(err)
		}
		want := &etcd.Answer{
			Cluster: etcdpage.ID(status.Header.GetClusterId()), Member: id, Leader: id, Version: strings.TrimPrefix(versions.EtcdVersion, "v"),
			Alarms: alarms, Members: []etcd.Listed{{ID: id, Name: "dev-etcd-0", PeerURLs: []string{member.PeerURL}}}, Revision: 1,
		}
		if diff := cmp.Diff(want, answer); diff != "" {
			t.Errorf("it answers otherwise (-want +got):\n%s", diff)
		}
	}
}

func TestAMemberWithoutAQuorumGivesOnlyWhatItHoldsByItself(t *testing.T) {
	t.Parallel()
	members, files := signedIn(t)
	cluster := testetcd.StartCluster(t, 3, func(_ int, cfg *testetcd.Config) { cfg.TLS = files })
	members.Dial = to(cluster.Members[0].ClientURL)
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	if answer, err := members.Ask(t.Context(), "dev", set, pod); err != nil || answer.NotRead != nil || len(answer.Members) != 3 || answer.Leader == 0 {
		t.Fatalf("of three members the first answers %+v, %v", answer, err)
	}
	cluster.Members[1].Kill()
	cluster.Members[2].Kill()
	answer, err := members.Ask(t.Context(), "dev", set, pod)
	if err != nil || answer.NotRead == nil || answer.Members != nil || answer.Revision != 0 {
		t.Errorf("alone of three it answers %+v, %v", answer, err)
	}
	if revision, err := members.Held(t.Context(), "dev", set, pod, answer); err != nil || revision != 1 {
		t.Errorf("alone of three it holds the revision %d, %v", revision, err)
	}
}

func TestWhatAnotherMemberAnswersAfterTheFirstIsNoAnswer(t *testing.T) {
	t.Parallel()
	members, files := signedIn(t)
	cluster := testetcd.StartCluster(t, 2, func(_ int, cfg *testetcd.Config) { cfg.TLS = files })
	lone := testetcd.Start(t, testetcd.Config{Name: "dev-etcd-0", TLS: files})
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	first := cluster.Members[0].ClientURL
	members.Dial = to(first)
	asked, err := members.Ask(t.Context(), "dev", set, pod)
	if err != nil {
		t.Fatal(err)
	}
	for name, next := range map[string]string{"another member": cluster.Members[1].ClientURL, "another cluster's member": lone.ClientURL} {
		t.Run(name, func(t *testing.T) {
			for switched := range int32(4) {
				var dials atomic.Int32
				members := &etcd.Client{Secrets: members.Secrets, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
					if strings.HasSuffix(address, ":2381") || dials.Add(1) <= switched {
						return to(first)(ctx, network, address)
					}
					return to(next)(ctx, network, address)
				}}
				answer, err := members.Ask(t.Context(), "dev", set, pod)
				if mixed := dials.Load() > switched && switched > 0; mixed == (err == nil) {
					t.Errorf("after %d of %d dials it is asked, and the answer is %+v, %v", switched, dials.Load(), answer, err)
				}
			}
			other := &etcd.Client{Secrets: members.Secrets, Dial: to(next)}
			if revision, err := other.Held(t.Context(), "dev", set, pod, asked); err == nil {
				t.Errorf("it holds the revision %d for the one that was asked before", revision)
			}
		})
	}
}

func TestWhomAMemberIsConnectedToAndWhomItSendsADatabaseIsReadFromItsMetrics(t *testing.T) {
	t.Parallel()
	members, files := signedIn(t)
	cluster := testetcd.StartCluster(t, 2, func(_ int, cfg *testetcd.Config) { cfg.TLS = files })
	set, pod := rendered(t, inputs(1)), podAt("10.244.0.1")
	members.Dial = to(cluster.Members[0].ClientURL)
	asked, err := members.Ask(t.Context(), "dev", set, pod)
	if err != nil {
		t.Fatal(err)
	}
	local := strconv.FormatUint(uint64(asked.Member), 16)
	for name, c := range map[string]struct {
		code             int
		metrics, failure string
		connected, sends []etcdpage.ID
	}{
		"both": {
			code: http.StatusOK,
			metrics: `# TYPE etcd_network_active_peers gauge
etcd_network_active_peers{Local="` + local + `",Remote="a1"} 1
etcd_network_active_peers{Local="` + local + `",Remote="b2"} 0
# TYPE etcd_network_snapshot_send_inflights_total gauge
etcd_network_snapshot_send_inflights_total{To="ffffffffffffffff"} 1
etcd_network_snapshot_send_inflights_total{To="a1"} 0
`,
			connected: []etcdpage.ID{0xa1}, sends: []etcdpage.ID{0xffffffffffffffff},
		},
		"neither":               {code: http.StatusOK, metrics: "# TYPE process_open_fds gauge\nprocess_open_fds 7\n"},
		"a refusal":             {code: http.StatusServiceUnavailable, failure: "HTTP status 503"},
		"another member's":      {code: http.StatusOK, metrics: "# TYPE etcd_network_active_peers gauge\netcd_network_active_peers{Local=\"1\",Remote=\"a1\"} 1\n", failure: "they are of the member 1"},
		"another page":          {code: http.StatusOK, metrics: "<html>\n", failure: "they are not etcd's metrics"},
		"an ID that is not one": {code: http.StatusOK, metrics: "# TYPE etcd_network_active_peers gauge\netcd_network_active_peers{Remote=\"x\"} 1\n", failure: "read the label Remote of the metric etcd_network_active_peers"},
	} {
		t.Run(name, func(t *testing.T) {
			helper := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/metrics" {
					t.Errorf("the metrics are asked for at %s", r.URL.Path)
				}
				w.WriteHeader(c.code)
				_, _ = w.Write([]byte(c.metrics))
			}))
			defer helper.Close()
			members := &etcd.Client{Secrets: members.Secrets, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
				if strings.HasSuffix(address, ":2381") {
					return to(helper.URL)(ctx, network, address)
				}
				return to(cluster.Members[0].ClientURL)(ctx, network, address)
			}}
			answer, err := members.Ask(t.Context(), "dev", set, pod)
			if err != nil || answer.NotRead != nil {
				t.Fatalf("it answers %+v, %v", answer, err)
			}
			if !slices.Equal(answer.Connected, c.connected) || !slices.Equal(answer.Sends, c.sends) {
				t.Errorf("it is connected to %v and sends to %v, want %v and %v", answer.Connected, answer.Sends, c.connected, c.sends)
			}
			if c.failure == "" && answer.Unmeasured != nil || c.failure != "" && (answer.Unmeasured == nil || !strings.Contains(answer.Unmeasured.Error(), c.failure)) {
				t.Errorf("the metrics fail with %v, want %q", answer.Unmeasured, c.failure)
			}
		})
	}
}

func TestACallThatFindsNoConnectionSaysWhyAndNoLogOfTheClientDoes(t *testing.T) {
	t.Parallel()
	c, err := etcd.Connect(t.Context(), "http://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if c.GetLogger().Core().Enabled(zapcore.ErrorLevel) {
		t.Error("etcd's client writes lines of its own, want none")
	}
	for name, call := range map[string]func(context.Context) error{
		"a read": func(ctx context.Context) error { _, err := c.Get(ctx, "/key"); return err },
		"a transaction": func(ctx context.Context) error {
			_, err := c.Txn(ctx).Then(clientv3.OpPut("/key", "")).Commit()
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := call(ctx); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "dial tcp 127.0.0.1:1: connect: connection refused") {
				t.Errorf("a call to an address where nothing listens returned %v, want its deadline and the refused connection", err)
			}
		})
	}
}

type busyMember struct {
	etcdserverpb.UnimplementedMaintenanceServer
	asked, over chan struct{}
}

func (m *busyMember) Defragment(context.Context, *etcdserverpb.DefragmentRequest) (*etcdserverpb.DefragmentResponse, error) {
	close(m.asked)
	<-m.over
	return &etcdserverpb.DefragmentResponse{}, nil
}

func TestAMemberThatFallsSilentInTheMiddleOfACallIsGivenUp(t *testing.T) {
	t.Parallel()
	listen := func() net.Listener {
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
	behind, front := listen(), listen()
	member := &busyMember{asked: make(chan struct{}), over: make(chan struct{})}
	server := grpc.NewServer()
	etcdserverpb.RegisterMaintenanceServer(server, member)
	go func() { _ = server.Serve(behind) }()
	t.Cleanup(func() { close(member.over); server.Stop() })
	go func() {
		here, err := front.Accept()
		if err != nil {
			return
		}
		there, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", behind.Addr().String())
		if err != nil {
			return
		}
		t.Cleanup(func() { _, _ = here.Close(), there.Close() })
		until := func(to, from net.Conn) {
			buffer := make([]byte, 4<<10)
			for {
				n, err := from.Read(buffer)
				select {
				case <-member.asked:
					return
				default:
				}
				if _, failed := to.Write(buffer[:n]); err != nil || failed != nil {
					return
				}
			}
		}
		go until(here, there)
		until(there, here)
	}()
	endpoint := "http://" + front.Addr().String()
	c, err := etcd.Connect(t.Context(), endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err = c.Defragment(ctx, endpoint)
	if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "keepalive ping failed") {
		t.Errorf("a call to a member that fell silent returned %v, want its unanswered pings within a minute", err)
	}
}
