// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// Client names the etcd's endpoint and what signs a client in to it.
type Client struct {
	Endpoint        string
	CASecret, CAKey string
	// Certificate is a Secret of type kubernetes.io/tls.
	Certificate string
}

func (s *Store) Client() (*Client, error) {
	refs := s.etcd.Spec.Etcd.ClientUrlTLS
	if refs == nil {
		return nil, fmt.Errorf("no client TLS in Etcd %s", s.etcd.Name)
	}
	host, port := Endpoint(s.etcd.Name)
	return &Client{
		Endpoint:    "https://" + host + "." + s.etcd.Namespace + ".svc:" + strconv.Itoa(int(port)),
		CASecret:    refs.TLSCASecretRef.Name,
		CAKey:       ptr.Deref(refs.TLSCASecretRef.DataKey, lodiav1alpha1.CACertKey),
		Certificate: refs.ClientTLSSecretRef.Name,
	}, nil
}

func (e *Engine) Dial(ctx context.Context, reader client.Reader, s *Store) (*clientv3.Client, error) {
	names, err := s.Client()
	if err != nil {
		return nil, err
	}
	read := func(name string) (*corev1.Secret, error) {
		secret := &corev1.Secret{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: s.etcd.Namespace, Name: name}, secret); err != nil {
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
	return clientv3.New(clientv3.Config{
		Context:     ctx,
		Endpoints:   []string{names.Endpoint},
		DialTimeout: 5 * time.Second,
		TLS:         &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: roots, MinVersion: tls.VersionTLS12},
	})
}
