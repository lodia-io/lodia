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
	// Answer is asked before each request is sent, by what Take names it, and an error is the answer to that.
	Answer func(request string) error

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

func (r *Requests) add(verb string, obj any, name string) error {
	kind := reflect.Indirect(reflect.ValueOf(obj)).Type().Name()
	if o, ok := obj.(runtime.Object); ok {
		kind = cmp.Or(o.GetObjectKind().GroupVersionKind().Kind, kind)
	}
	if o, ok := obj.(metav1.Object); ok && name == "" {
		name = o.GetName()
	}
	request := strings.TrimSpace(verb + " " + kind + " " + name)
	r.mu.Lock()
	r.sent = append(r.sent, request)
	r.mu.Unlock()
	if r.Answer == nil {
		return nil
	}
	return r.Answer(request)
}

func (r *Requests) Server(c client.WithWatch) client.WithWatch {
	funcs := r.writes()
	funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := r.add("get", obj, key.Name); err != nil {
			return err
		}
		return c.Get(ctx, key, obj, opts...)
	}
	funcs.List = func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := r.add("list", list, ""); err != nil {
			return err
		}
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
			if err := r.add("create", obj, ""); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := r.add("delete", obj, ""); err != nil {
				return err
			}
			return c.Delete(ctx, obj, opts...)
		},
		DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
			if err := r.add("delete all of", obj, ""); err != nil {
				return err
			}
			return c.DeleteAllOf(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := r.add("update", obj, ""); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := r.add("patch", obj, ""); err != nil {
				return err
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if err := r.add("apply", obj, ""); err != nil {
				return err
			}
			return c.Apply(ctx, obj, opts...)
		},
		SubResourceCreate: func(ctx context.Context, c client.Client, subResource string, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
			if err := r.add("create "+subResource+" of", obj, ""); err != nil {
				return err
			}
			return c.SubResource(subResource).Create(ctx, obj, sub, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if err := r.add("update "+subResource+" of", obj, ""); err != nil {
				return err
			}
			return c.SubResource(subResource).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if err := r.add("patch "+subResource+" of", obj, ""); err != nil {
				return err
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, subResource string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			if err := r.add("apply "+subResource+" of", obj, ""); err != nil {
				return err
			}
			return c.SubResource(subResource).Apply(ctx, obj, opts...)
		},
	}
}
