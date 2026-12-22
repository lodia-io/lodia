// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"cmp"
	"context"
	"reflect"
	"strings"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type Requests struct {
	mu   sync.Mutex
	sent []string
}

func (r *Requests) Sent() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sent)
}

// Take is what was sent since the last Take, each by its verb, its kind and its name.
func (r *Requests) Take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	sent := r.sent
	r.sent = nil
	return sent
}

func (r *Requests) add(verb string, obj any, name string) {
	kind := reflect.Indirect(reflect.ValueOf(obj)).Type().Name()
	if o, ok := obj.(runtime.Object); ok {
		kind = cmp.Or(o.GetObjectKind().GroupVersionKind().Kind, kind)
	}
	if o, ok := obj.(metav1.Object); ok && name == "" {
		name = o.GetName()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent = append(r.sent, strings.TrimSpace(verb+" "+kind+" "+name))
}

func (r *Requests) Server(c client.WithWatch) client.WithWatch {
	funcs := r.writes()
	funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		r.add("get", obj, key.Name)
		return c.Get(ctx, key, obj, opts...)
	}
	funcs.List = func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		r.add("list", list, "")
		return c.List(ctx, list, opts...)
	}
	return interceptor.NewClient(c, funcs)
}

func (r *Requests) Writes(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, r.writes())
}

func (r *Requests) writes() interceptor.Funcs {
	return interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			r.add("create", obj, "")
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			r.add("delete", obj, "")
			return c.Delete(ctx, obj, opts...)
		},
		DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
			r.add("delete all of", obj, "")
			return c.DeleteAllOf(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			r.add("update", obj, "")
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			r.add("patch", obj, "")
			return c.Patch(ctx, obj, patch, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			r.add("apply", obj, "")
			return c.Apply(ctx, obj, opts...)
		},
		SubResourceCreate: func(ctx context.Context, c client.Client, subResource string, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
			r.add("create "+subResource+" of", obj, "")
			return c.SubResource(subResource).Create(ctx, obj, sub, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			r.add("update "+subResource+" of", obj, "")
			return c.SubResource(subResource).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			r.add("patch "+subResource+" of", obj, "")
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, subResource string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			r.add("apply "+subResource+" of", obj, "")
			return c.SubResource(subResource).Apply(ctx, obj, opts...)
		},
	}
}
