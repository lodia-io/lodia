// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
)

// discreet drops from the error of a write of a Secret what a policy or a webhook said, which may repeat the Secret.
// Conditions and the log quote such an error.
type discreet struct{ client.Client }

func (d discreet) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return d.of(obj, d.Client.Create(ctx, obj, opts...))
}

func (d discreet) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return d.of(obj, d.Client.Patch(ctx, obj, patch, opts...))
}

func (d discreet) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return d.of(obj, d.Client.Delete(ctx, obj, opts...))
}

func (d discreet) Apply(ctx context.Context, configuration runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	err := d.Client.Apply(ctx, configuration, opts...)
	if err == nil {
		return nil
	}
	content, unread := consistency.Content(configuration)
	if unread != nil {
		return apistatus.OfSecret(err)
	}
	return d.of(content, err)
}

func (d discreet) of(obj runtime.Object, err error) error {
	if err == nil {
		return nil
	}
	if gvk, unknown := d.GroupVersionKindFor(obj); unknown == nil && gvk != corev1.SchemeGroupVersion.WithKind("Secret") {
		return err
	}
	return apistatus.OfSecret(err)
}
