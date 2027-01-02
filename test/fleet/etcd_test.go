// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package fleet

import (
	"context"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/etcdpage"
)

type etcds struct {
	client.Client
	tenants *tenantServer
}

func (e etcds) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return ctrl.Result{}, client.IgnoreNotFound(etcdtest.Pass(ctx, e.Client, req.NamespacedName, func(ctx context.Context, pod *corev1.Pod) error {
		return etcdtest.Runs(ctx, e.Client, pod, e.tenants.serves)
	}))
}

type member struct {
	mu      sync.Mutex
	pod     *corev1.Pod
	page    etcdpage.Page
	cluster *etcdpage.ID
}

func (m *member) stands() (*corev1.Pod, etcdpage.Page) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pod, m.page
}

func (s *tenantServer) serves(pod *corev1.Pod) bool {
	t, helper := s.tenant(pod.Namespace), net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(etcdpage.PortHelper))
	s.mu.Lock()
	if other := s.helpers[helper]; other != nil && other != t {
		s.unexpected.Add(1)
	}
	s.helpers[helper] = t
	s.mu.Unlock()

	m := &t.etcd
	m.mu.Lock()
	defer m.mu.Unlock()
	page := etcdpage.Page{Pod: string(pod.UID), State: etcdpage.StateNoData, Waits: "a word", Understands: etcdpage.Understands}
	if m.page.Pod == page.Pod {
		page.Word = m.page.Word
	}
	switch word, err := etcdpage.ReadWord([]byte(pod.Annotations[lodiav1alpha1.EtcdStartAnnotation])); {
	case err != nil || word != nil && word.From != etcdpage.FromEmpty:
		s.unexpected.Add(1)
	case word != nil:
		cluster := word.Cluster(flagOf(pod, "control-plane"), flagOf(pod, "initial-advertise-peer-urls"))
		page.Word, page.State, page.Tried, page.Waits = word.ID, etcdpage.StateTried, &etcdpage.Trial{Cluster: cluster}, "go"
		if word.Go && m.cluster == nil {
			m.cluster = &cluster
		}
	}
	if m.cluster != nil {
		page.State, page.Cluster, page.Tried, page.Waits = etcdpage.StateRuns, m.cluster, nil, ""
	}
	m.pod, m.page = pod.DeepCopy(), page
	return m.cluster != nil
}

func flagOf(pod *corev1.Pod, name string) string {
	for _, c := range pod.Spec.Containers {
		for _, arg := range slices.Concat(c.Command, c.Args) {
			if value, ok := strings.CutPrefix(arg, "--"+name+"="); ok {
				return strings.ReplaceAll(value, "$(POD_NAME)", pod.Name)
			}
		}
	}
	return ""
}

func (s *tenantServer) servePage(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	t := s.helpers[r.Host]
	s.mu.Unlock()
	if t == nil || r.Method != http.MethodGet || r.URL.Path != etcdpage.StartPath {
		s.unexpected.Add(1)
		http.NotFound(w, r)
		return
	}
	s.record.etcdAsked("the helper's page")
	_, page := t.etcd.stands()
	s.writeJSON(w, page)
}

type etcdConn struct {
	net.Conn
	tenant *stubTenant
	record *recorder
	closed sync.Once

	mu    sync.Mutex
	asked []string
}

func (c *etcdConn) RemoteAddr() net.Addr { return c }
func (c *etcdConn) Network() string      { return "tcp" }
func (c *etcdConn) String() string       { return c.tenant.namespace }

func (c *etcdConn) Close() error {
	c.closed.Do(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.record.etcdAsked(strings.Join(c.asked, " + "))
	})
	return c.Conn.Close()
}

func (c *etcdConn) asks(what string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, what)
}

func (s *tenantServer) startEtcd(t *testing.T, endpoint string) {
	t.Helper()
	etcd, err := grpc.NewClient(strings.TrimPrefix(endpoint, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	s.kv, s.cluster, s.maintenance = etcdserverpb.NewKVClient(etcd), etcdserverpb.NewClusterClient(etcd), etcdserverpb.NewMaintenanceClient(etcd)
	server := grpc.NewServer(grpc.UnknownServiceHandler(s.serveEtcd))
	go func() {
		_ = server.Serve(&chanListener{conns: s.etcdConns, address: s.listener.Addr(), closed: make(chan struct{})})
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = etcd.Close()
	})
}

func (s *tenantServer) serveEtcd(_ any, stream grpc.ServerStream) error {
	from, _ := peer.FromContext(stream.Context())
	conn := from.Addr.(*etcdConn)
	pod, page := conn.tenant.etcd.stands()
	ours := func(header *etcdserverpb.ResponseHeader) { header.ClusterId = uint64(*page.Cluster) }
	switch method, _ := grpc.MethodFromServerStream(stream); method {
	case etcdserverpb.KV_Range_FullMethodName:
		return forward(stream, s.kv.Range, func(req *etcdserverpb.RangeRequest) { conn.asks("Range " + string(req.GetKey())) },
			func(res *etcdserverpb.RangeResponse) { ours(res.GetHeader()) })
	case etcdserverpb.Maintenance_Status_FullMethodName:
		return forward(stream, s.maintenance.Status, func(*etcdserverpb.StatusRequest) { conn.asks("Status") },
			func(res *etcdserverpb.StatusResponse) { ours(res.GetHeader()) })
	case etcdserverpb.Cluster_MemberList_FullMethodName:
		return forward(stream, s.cluster.MemberList, func(*etcdserverpb.MemberListRequest) { conn.asks("MemberList") },
			func(res *etcdserverpb.MemberListResponse) {
				ours(res.GetHeader())
				for _, m := range res.GetMembers() {
					m.Name, m.PeerURLs, m.ClientURLs = flagOf(pod, "name"), []string{flagOf(pod, "initial-advertise-peer-urls")}, []string{flagOf(pod, "advertise-client-urls")}
				}
			})
	default:
		s.unexpected.Add(1)
		return status.Error(codes.Unimplemented, method)
	}
}

func forward[Q, A any](stream grpc.ServerStream, to func(context.Context, *Q, ...grpc.CallOption) (*A, error), asked func(*Q), answers func(*A)) error {
	req := new(Q)
	if err := stream.RecvMsg(req); err != nil {
		return err
	}
	asked(req)
	res, err := to(stream.Context(), req)
	if err != nil {
		return err
	}
	answers(res)
	return stream.SendMsg(res)
}
