// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (rotation || upgrade)

package e2e

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func runWeb(ctx context.Context, t *testing.T, access *tenantAccess, node string) *corev1.Pod {
	t.Helper()
	web := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: "web"},
		Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{
			Name:  "web",
			Image: agnhost,
			Args:  []string{"netexec", "--http-port=8080"},
			Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
		}}},
	}
	create(ctx, t, access.client, web)
	until(ctx, t, 3*time.Minute, "pod web runs on node "+node, func(ctx context.Context) error {
		if err := access.client.Get(ctx, client.ObjectKeyFromObject(web), web); err != nil {
			return err
		}
		return running(web)
	})
	return web
}
