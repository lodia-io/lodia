// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/ownership"
)

// Kubeconfig is Lodia's own for the tenant.
func Kubeconfig(ctx context.Context, copies, live client.Reader, cp *lodiav1alpha1.ControlPlane) ([]byte, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(cp.Name)}
	secret := &corev1.Secret{}
	err := copies.Get(ctx, key, secret)
	// Read live, since the cache never decides that another owner keeps it.
	if err == nil && ownership.ControlledElsewhere(secret, cp) != nil {
		secret = &corev1.Secret{}
		err = live.Get(ctx, key, secret)
	}
	if err != nil {
		return nil, fmt.Errorf("read Secret %s: %w", key.Name, err)
	}
	if owner := ownership.ControlledElsewhere(secret, cp); owner != nil {
		return nil, errors.New(ownership.ControlledBy("Secret "+key.Name, owner))
	}
	return secret.Data[lodiav1alpha1.KubeconfigKey], nil
}

// NewForPod is a client of one pod that runs the tenant's API server.
func NewForPod(kubeconfig []byte, pod *corev1.Pod, opts Options) (*Client, error) {
	cfg, err := Config(kubeconfig)
	if err != nil {
		return nil, err
	}
	server, err := url.Parse(cfg.Host)
	if err != nil {
		return nil, err
	}
	// The pod shows the API server's certificate, at an address of its own.
	if cfg.ServerName == "" {
		cfg.ServerName = server.Hostname()
	}
	cfg.Host = "https://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(contract.APIServerPort))
	return New(cfg, opts)
}
