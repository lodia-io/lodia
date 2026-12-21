// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

type Requests struct{ sent atomic.Int32 }

func (r *Requests) Sent() int { return int(r.sent.Load()) }

// Cache is c as a cache that holds behind for its ControlPlane: its reads are no requests, and its writes are.
func (r *Requests) Cache(c client.WithWatch, behind *lodiav1alpha1.ControlPlane) client.WithWatch {
	funcs := r.writes()
	funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok && key == client.ObjectKeyFromObject(behind) {
			behind.DeepCopyInto(cp)
			return nil
		}
		return c.Get(ctx, key, obj, opts...)
	}
	return interceptor.NewClient(c, funcs)
}

func (r *Requests) Server(c client.WithWatch) client.WithWatch {
	funcs := r.writes()
	funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		r.sent.Add(1)
		return c.Get(ctx, key, obj, opts...)
	}
	funcs.List = func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		r.sent.Add(1)
		return c.List(ctx, list, opts...)
	}
	return interceptor.NewClient(c, funcs)
}

func (r *Requests) writes() interceptor.Funcs {
	return interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			r.sent.Add(1)
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			r.sent.Add(1)
			return c.Delete(ctx, obj, opts...)
		},
		DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
			r.sent.Add(1)
			return c.DeleteAllOf(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			r.sent.Add(1)
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			r.sent.Add(1)
			return c.Patch(ctx, obj, patch, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			r.sent.Add(1)
			return c.Apply(ctx, obj, opts...)
		},
		SubResourceCreate: func(ctx context.Context, c client.Client, subResource string, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
			r.sent.Add(1)
			return c.SubResource(subResource).Create(ctx, obj, sub, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			r.sent.Add(1)
			return c.SubResource(subResource).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			r.sent.Add(1)
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, subResource string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			r.sent.Add(1)
			return c.SubResource(subResource).Apply(ctx, obj, opts...)
		},
	}
}
