// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid_test

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestMain(m *testing.M) {
	if err := os.Setenv("HTTPS_PROXY", "http://127.0.0.1:1"); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

func storeWithTLS(t *testing.T) *etcddruid.Store {
	t.Helper()
	s := runtime.NewScheme()
	if err := druidv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	etcd.Spec.Etcd.ClientUrlTLS = &druidv1alpha1.TLSConfig{TLSCASecretRef: druidv1alpha1.SecretReference{DataKey: new(lodiav1alpha1.CACertKey)}}
	store, err := (&etcddruid.Engine{}).Get(t.Context(), fake.NewClientBuilder().WithScheme(s).WithObjects(etcd).Build(), &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestOnlyTheOperatorsAddressOfAnEtcdNamesItsNamespace(t *testing.T) {
	store := storeWithTLS(t)
	if host, port := etcddruid.Endpoint("dev-etcd"); host != "dev-etcd-client" || port != 2379 {
		t.Errorf("the API server reaches its etcd at %s:%d, want dev-etcd-client:2379", host, port)
	}
	dialed := store.Client()
	if want := "https://dev-etcd-client.team-a.svc:2379"; dialed.Endpoint != want {
		t.Errorf("the operator dials %s, want %s", dialed.Endpoint, want)
	}
}

func TestACallThatFindsNoConnectionSaysWhyAndNoLogOfTheClientDoes(t *testing.T) {
	t.Parallel()
	c, err := etcddruid.Connect(t.Context(), "http://127.0.0.1:1", nil)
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

func TestAnEtcdIsDialedPastTheProxyOfTheEnvironment(t *testing.T) {
	t.Parallel()
	const notExemptAsLoopback = "0.0.0.0"
	c, err := etcddruid.Connect(t.Context(), strings.Replace(testetcd.Start(t, testetcd.Config{}).ClientURL, "127.0.0.1", notExemptAsLoopback, 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := c.Get(ctx, "/key"); err != nil {
		t.Errorf("with HTTPS_PROXY set, a read of an etcd returned %v, want its answer and no word to the proxy", err)
	}
}

func TestTheSecretsOfADialAreWaitedForAMinuteAtMost(t *testing.T) {
	var limits []time.Duration
	silent := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
		Get: func(ctx context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
			if deadline, ok := ctx.Deadline(); ok {
				limits = append(limits, time.Until(deadline))
			}
			return errors.New("no answer")
		},
	})
	if c, err := (&etcddruid.Engine{}).Dial(t.Context(), silent, storeWithTLS(t)); err == nil {
		_ = c.Close()
		t.Error("a dial without its Secrets made a client")
	}
	if len(limits) == 0 || limits[0] > time.Minute {
		t.Errorf("the reads of the Secrets end after %v, want within a minute", limits)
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
	c, err := etcddruid.Connect(t.Context(), endpoint, nil)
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
