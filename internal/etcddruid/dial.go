// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Client names the etcd's endpoint and what signs a client in to it.
type Client struct {
	Endpoint        string
	CASecret, CAKey string
	// Certificate is a Secret of type kubernetes.io/tls.
	Certificate string
}

func (s *Store) Client() *Client {
	refs := s.etcd.Spec.Etcd.ClientUrlTLS
	host, port := Endpoint(s.etcd.Name)
	return &Client{
		Endpoint:    "https://" + host + "." + s.etcd.Namespace + ".svc:" + strconv.Itoa(int(port)),
		CASecret:    refs.TLSCASecretRef.Name,
		CAKey:       *refs.TLSCASecretRef.DataKey,
		Certificate: refs.ClientTLSSecretRef.Name,
	}
}

func (e *Engine) Dial(ctx context.Context, reader client.Reader, s *Store) (*clientv3.Client, error) {
	names := s.Client()
	// The pass that dials can be one without a time limit.
	reading, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	read := func(name string) (*corev1.Secret, error) {
		secret := &corev1.Secret{}
		if err := reader.Get(reading, client.ObjectKey{Namespace: s.etcd.Namespace, Name: name}, secret); err != nil {
			return nil, fmt.Errorf("read Secret %s: %w", name, err)
		}
		return secret, nil
	}
	leaf, err := read(names.Certificate)
	if err != nil {
		return nil, err
	}
	certificate, err := tls.X509KeyPair(leaf.Data[corev1.TLSCertKey], leaf.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return nil, fmt.Errorf("read the key pair in Secret %s: %w", leaf.Name, err)
	}
	bundle, err := read(names.CASecret)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle.Data[names.CAKey]) {
		return nil, fmt.Errorf("no CA certificate in Secret %s", bundle.Name)
	}
	var options []grpc.DialOption
	if e.DialContext != nil {
		options = append(options, grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) { return e.DialContext(ctx, "tcp", address) }))
	}
	return Connect(ctx, names.Endpoint, &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: roots, MinVersion: tls.VersionTLS12}, options...)
}

// Connect makes a client that writes no log of its own, since its errors hold the cause.
// It ignores the environment's proxy, which the object store may need.
// It pings a member that keeps a call waiting, as kube-apiserver's client does: without that only the kernel finds that a node is gone, after hours
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L61-L65,
// grpc@v1.86.0 internal/tcp_keepalive_unix.go#L30-L54).
// etcd answers a ping while it compacts or defragments, too, and refuses only one within five seconds of the last (etcd@v3.5.27 server/embed/config.go#L61).
func Connect(ctx context.Context, endpoint string, credentials *tls.Config, options ...grpc.DialOption) (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Context:              ctx,
		Endpoints:            []string{endpoint},
		DialTimeout:          5 * time.Second,
		DialKeepAliveTime:    30 * time.Second,
		DialKeepAliveTimeout: 10 * time.Second,
		TLS:                  credentials,
		Logger:               zap.NewNop(),
		DialOptions:          append(options, grpc.WithNoProxy(), grpc.WithChainUnaryInterceptor(withCause)),
	})
}

// withCause names what kept a call from a connection until its time was over.
// The client writes that into its log alone and returns the error of the context
// (etcd@v3.7.5 client/v3/client.go#L604-L627, grpc@v1.86.0 picker_wrapper.go#L122-L135).
func withCause(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoke(ctx, method, req, reply, conn, opts...)
	if cause, unconnected := strings.CutPrefix(status.Convert(err).Message(), "latest balancer error: "); unconnected {
		return fmt.Errorf("%s: %w", cause, ctx.Err())
	}
	return err
}
