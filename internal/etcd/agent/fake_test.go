// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	fakeMember  = 0xa1
	fakeCluster = 0xc1
)

type fakeEtcd struct {
	etcdserverpb.UnimplementedMaintenanceServer
	etcdserverpb.UnimplementedKVServer

	url   string
	files *testetcd.TLS

	mu       sync.Mutex
	stands   etcdserverpb.StatusResponse
	revision int64
	database []byte
	version  string
	quorum   error
	silent   chan struct{}
	missed   []bool
	asked    int
	reading  chan struct{}
	patience time.Duration
	stop     func()
	send     func(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error
	streams  int
	closed   chan struct{}
}

func startFake(t *testing.T) *fakeEtcd {
	t.Helper()
	f := &fakeEtcd{files: testetcd.NewTLS(t), revision: 7, database: random(300 << 10), version: "3.7.0", send: sendWhole, closed: make(chan struct{}, 100)}
	f.stands.Header = &etcdserverpb.ResponseHeader{MemberId: fakeMember, ClusterId: fakeCluster}
	f.stands.Leader = fakeMember
	f.stands.DbSize, f.stands.DbSizeInUse, f.stands.DbSizeQuota = 1<<20, 1<<20, 1<<30
	f.serve(t, "127.0.0.1:0")
	return f
}

func (f *fakeEtcd) serve(t *testing.T, address string) {
	t.Helper()
	pair, err := tls.LoadX509KeyPair(f.files.Cert, f.files.Key)
	if err != nil {
		t.Fatal(err)
	}
	pem, err := os.ReadFile(f.files.CACert)
	if err != nil {
		t.Fatal(err)
	}
	ca := x509.NewCertPool()
	ca.AppendCertsFromPEM(pem)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	f.url = "https://" + listener.Addr().String()
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{pair}, ClientCAs: ca, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12})))
	etcdserverpb.RegisterMaintenanceServer(server, f)
	etcdserverpb.RegisterKVServer(server, f)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	f.stop = server.Stop
}

func random(size int) []byte {
	out := make([]byte, size)
	source := rand.NewChaCha8([32]byte{1})
	_, _ = source.Read(out)
	return out
}

func (f *fakeEtcd) set(change func(f *fakeEtcd)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *fakeEtcd) leads(yes bool) {
	f.set(func(f *fakeEtcd) {
		f.stands.Leader = fakeMember
		if !yes {
			f.stands.Leader++
		}
	})
}

func (f *fakeEtcd) opened() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.streams
}

func (f *fakeEtcd) Status(ctx context.Context, _ *etcdserverpb.StatusRequest) (*etcdserverpb.StatusResponse, error) {
	f.mu.Lock()
	silent, missed := f.silent, f.asked < len(f.missed) && f.missed[f.asked]
	f.asked++
	answer := &etcdserverpb.StatusResponse{
		Header: &etcdserverpb.ResponseHeader{MemberId: f.stands.GetHeader().GetMemberId(), ClusterId: f.stands.GetHeader().GetClusterId()},
		Leader: f.stands.GetLeader(), IsLearner: f.stands.GetIsLearner(), StorageVersion: cmp.Or(f.version, "3.5.0"),
		DbSize: f.stands.GetDbSize(), DbSizeInUse: f.stands.GetDbSizeInUse(), DbSizeQuota: f.stands.GetDbSizeQuota(),
	}
	f.mu.Unlock()
	if silent != nil {
		select {
		case <-silent:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if missed {
		return nil, status.Error(codes.Unavailable, "etcdserver: no answer")
	}
	return answer, nil
}

func (f *fakeEtcd) Range(ctx context.Context, request *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	f.mu.Lock()
	reading := f.reading
	f.mu.Unlock()
	if reading != nil {
		reading <- struct{}{}
		<-reading
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if until, ok := ctx.Deadline(); ok {
		f.patience = time.Until(until)
	}
	if f.quorum != nil && !request.GetSerializable() {
		return nil, f.quorum
	}
	return &etcdserverpb.RangeResponse{Header: &etcdserverpb.ResponseHeader{
		MemberId: f.stands.GetHeader().GetMemberId(), ClusterId: f.stands.GetHeader().GetClusterId(), Revision: f.revision,
	}}, nil
}

func (f *fakeEtcd) Snapshot(_ *etcdserverpb.SnapshotRequest, stream etcdserverpb.Maintenance_SnapshotServer) error {
	f.mu.Lock()
	f.streams++
	send, database, version := f.send, f.database, f.version
	f.mu.Unlock()
	defer func() { f.closed <- struct{}{} }()
	return send(&versioned{stream, version}, database)
}

type versioned struct {
	etcdserverpb.Maintenance_SnapshotServer
	version string
}

func (v *versioned) Send(message *etcdserverpb.SnapshotResponse) error {
	message.Version = v.version
	return v.Maintenance_SnapshotServer.Send(message)
}

const blobSize = 32 << 10

func sendDatabase(stream etcdserverpb.Maintenance_SnapshotServer, database []byte, upTo int) error {
	for sent := 0; sent < upTo; {
		n := min(blobSize, len(database)-sent)
		blob := database[sent : sent+n]
		sent += n
		if err := stream.Send(&etcdserverpb.SnapshotResponse{Blob: blob, RemainingBytes: uint64(len(database) - sent)}); err != nil {
			return err
		}
	}
	return nil
}

func sendWhole(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
	if err := sendDatabase(stream, database, len(database)); err != nil {
		return err
	}
	sum := sha256.Sum256(database)
	return stream.Send(&etcdserverpb.SnapshotResponse{Blob: sum[:]})
}

func sendAndHang(stream etcdserverpb.Maintenance_SnapshotServer, database []byte) error {
	if err := sendDatabase(stream, database, blobSize); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func beside(t *testing.T, change func(cfg *Config)) (*world, *fakeEtcd) {
	t.Helper()
	etcd := startFake(t)
	store := storetest.New(t, "saves")
	cfg := configFor(t, store, etcd.url, etcd.files)
	if change != nil {
		change(&cfg)
	}
	return prepare(t, cfg, store, etcd.files), etcd
}

func (f *fakeEtcd) letGo(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case <-f.closed:
	case <-time.After(within):
		t.Fatalf("etcd's stream is open after %s", within)
	}
}
