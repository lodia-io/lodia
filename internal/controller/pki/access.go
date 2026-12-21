// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"net"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"go.lodia.io/lodia/internal/tenantclient"
)

// trustTimeout bounds the exchange with the tenant, so that one which never answers leaves a pass the time to write its status.
const trustTimeout = 10 * time.Second

func (r *Reconciler) clientOf(key types.NamespacedName, kubeconfig []byte) (*tenantclient.Client, error) {
	r.mu.Lock()
	if r.clients == nil {
		r.clients = tenantclient.NewClients(r.options())
	}
	clients := r.clients
	r.mu.Unlock()
	return clients.Of(key, kubeconfig)
}

func (r *Reconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.clients != nil {
		r.clients.Forget(key)
	}
}

func (r *Reconciler) options() tenantclient.Options {
	return tenantclient.Options{Connections: 1, Timeout: trustTimeout, Dial: r.dial}
}

// dial reads Dial at each call, since tests change it under a client that exists already.
func (r *Reconciler) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if r.Dial != nil {
		return r.Dial(ctx, network, address)
	}
	return (&net.Dialer{}).DialContext(ctx, network, address)
}
