// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (ha || rotation || upgrade)

package e2e

import (
	"context"
	"net"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

func dialEtcd(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey) (*clientv3.Client, func()) {
	t.Helper()
	set, member := &appsv1.StatefulSet{}, &corev1.Pod{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, set); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdPodName(key.Name, 0)}, member); err != nil {
		t.Fatal(err)
	}
	local, stopForward := forward(t, cfg.Client().RESTConfig(), member, etcdpage.PortClients)
	through := &etcd.Client{Secrets: k8s, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, local)
	}}
	c, err := through.Connect(context.WithoutCancel(ctx), key.Name, set, member)
	if err != nil {
		stopForward()
		t.Fatal(err)
	}
	return c, func() {
		_ = c.Close()
		stopForward()
	}
}
