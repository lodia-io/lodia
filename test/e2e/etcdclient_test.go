// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (restore || rotation || upgrade)

package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

func dialEtcd(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey) (*clientv3.Client, func()) {
	t.Helper()
	etcd := &druidv1alpha1.Etcd{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, etcd); err != nil {
		t.Fatal(err)
	}
	refs := etcd.Spec.Etcd.ClientUrlTLS
	if refs == nil {
		t.Fatalf("Etcd %s has no client TLS", etcd.Name)
	}
	read := func(name string) *corev1.Secret {
		secret := &corev1.Secret{}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name}, secret); err != nil {
			t.Fatal(err)
		}
		return secret
	}
	leaf := read(refs.ClientTLSSecretRef.Name)
	certificate, err := tls.X509KeyPair(leaf.Data[corev1.TLSCertKey], leaf.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		t.Fatalf("Secret %s: %v", leaf.Name, err)
	}
	roots := x509.NewCertPool()
	if bundle := read(refs.TLSCASecretRef.Name); !roots.AppendCertsFromPEM(bundle.Data[ptr.Deref(refs.TLSCASecretRef.DataKey, lodiav1alpha1.CACertKey)]) {
		t.Fatalf("Secret %s holds no CA certificate", bundle.Name)
	}
	member := &corev1.Pod{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: etcd.Name + "-0"}, member); err != nil {
		t.Fatal(err)
	}
	local, stopForward := forward(t, cfg.Client().RESTConfig(), member, druidv1alpha1.GetClientPort(etcd))
	c, err := clientv3.New(clientv3.Config{
		Context:     context.WithoutCancel(ctx),
		Endpoints:   []string{"https://" + local},
		DialTimeout: 10 * time.Second,
		TLS:         &tls.Config{Certificates: []tls.Certificate{certificate}, RootCAs: roots, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		stopForward()
		t.Fatal(err)
	}
	return c, func() {
		_ = c.Close()
		stopForward()
	}
}
