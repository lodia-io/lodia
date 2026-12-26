// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package operator

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
)

// discreet drops from the error of a write of a Secret what a policy or a webhook said, which may repeat the Secret.
// Conditions and the log quote such an error.
type discreet struct{ client.Client }

// ofSecret marks the context of a write of a Secret.
type ofSecret struct{}

func (d discreet) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return d.write(ctx, obj, func(ctx context.Context) error { return d.Client.Create(ctx, obj, opts...) })
}

func (d discreet) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return d.write(ctx, obj, func(ctx context.Context) error { return d.Client.Patch(ctx, obj, patch, opts...) })
}

func (d discreet) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return d.write(ctx, obj, func(ctx context.Context) error { return d.Client.Delete(ctx, obj, opts...) })
}

func (d discreet) Apply(ctx context.Context, configuration runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	content, err := consistency.Content(configuration)
	if err != nil {
		return err
	}
	return d.write(ctx, content, func(ctx context.Context) error { return d.Client.Apply(ctx, configuration, opts...) })
}

func (d discreet) write(ctx context.Context, obj runtime.Object, send func(context.Context) error) error {
	if gvk, unknown := d.GroupVersionKindFor(obj); unknown == nil && gvk != corev1.SchemeGroupVersion.WithKind("Secret") {
		return send(ctx)
	}
	return apistatus.OfSecret(send(context.WithValue(ctx, ofSecret{}, true)))
}

// Warnings writes what the API server warns of into the log, as controller-runtime does by itself, but nothing of a write of a Secret.
type Warnings struct{ logf.KubeAPIWarningLogger }

func (w *Warnings) HandleWarningHeaderWithContext(ctx context.Context, code int, agent, text string) {
	if ctx.Value(ofSecret{}) == nil {
		w.KubeAPIWarningLogger.HandleWarningHeaderWithContext(ctx, code, agent, text)
	}
}
