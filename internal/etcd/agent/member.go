// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	answerWithin = 2 * time.Second
	quorumWithin = 5 * time.Second
)

// Files name etcd's CA and the member's server certificate with its key, which the agent also signs in to the member with.
type Files struct {
	CA, Cert, Key string
}

func (f Files) read() (tls.Certificate, *x509.CertPool, error) {
	pair, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pem, err := os.ReadFile(f.CA)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(pem) {
		return tls.Certificate{}, nil, fmt.Errorf("%s holds no certificate", f.CA)
	}
	return pair, ca, nil
}

type member struct {
	host  string
	files Files

	mu   sync.Mutex
	conn *grpc.ClientConn
}

func (m *member) connection() (*grpc.ClientConn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.conn != nil {
		return m.conn, nil
	}
	pair, ca, err := m.files.read()
	if err != nil {
		return nil, err
	}
	// passthrough resolves the name with each dial, where gRPC's own resolver keeps an answer for half a minute
	// (https://github.com/grpc/grpc-go/blob/v1.86.0/internal/resolver/dns/dns_resolver.go#L50-L52).
	m.conn, err = grpc.NewClient("passthrough:///"+m.host,
		grpc.WithNoProxy(),
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: ca, MinVersion: tls.VersionTLS12})),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, MaxDelay: 2 * time.Second},
			MinConnectTimeout: 2 * time.Second,
		}))
	return m.conn, err
}

func (m *member) status(ctx context.Context) (*etcdserverpb.StatusResponse, error) {
	conn, err := m.connection()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, answerWithin)
	defer cancel()
	return etcdserverpb.NewMaintenanceClient(conn).Status(ctx, &etcdserverpb.StatusRequest{})
}

type stand struct {
	revision        int64
	member, cluster etcdpage.ID
}

// quorum asks for a read that only a member with a quorum behind it can answer, and one that answers holds every write up to the revision.
func (m *member) quorum(ctx context.Context) (stand, error) {
	conn, err := m.connection()
	if err != nil {
		return stand{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, quorumWithin)
	defer cancel()
	answer, err := etcdserverpb.NewKVClient(conn).Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("/"), CountOnly: true})
	if err != nil {
		return stand{}, err
	}
	h := answer.GetHeader()
	return stand{revision: h.GetRevision(), member: etcdpage.ID(h.GetMemberId()), cluster: etcdpage.ID(h.GetClusterId())}, nil
}

func (m *member) snapshot(ctx context.Context) (etcdserverpb.Maintenance_SnapshotClient, error) {
	conn, err := m.connection()
	if err != nil {
		return nil, err
	}
	return etcdserverpb.NewMaintenanceClient(conn).Snapshot(ctx, &etcdserverpb.SnapshotRequest{})
}

// etcdSays leaves out gRPC's own text, which names a port that differs from one try to the next.
func etcdSays(err error) string {
	answer, ok := status.FromError(err)
	if !ok {
		return err.Error()
	}
	if strings.HasPrefix(answer.Message(), "etcdserver: ") {
		return answer.Message()
	}
	return answer.Code().String()
}
