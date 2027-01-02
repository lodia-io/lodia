// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"errors"
	"io"
	"strings"
)

// hiding is every store that this package hands out: it takes the values of the Secret out of a failure, in whichever words the store quotes them.
type hiding struct {
	store  backend
	values *strings.Replacer
}

func hide(store backend, secrets []string) *hiding {
	var values []string
	for _, secret := range secrets {
		// A store may quote a value of several lines in one.
		if line := strings.Join(strings.Fields(secret), " "); line != "" {
			values = append(values, strings.TrimSpace(secret), "…", line, "…")
		}
	}
	return &hiding{store: store, values: strings.NewReplacer(values...)}
}

func (h *hiding) put(ctx context.Context, key string, r *source) error {
	return without(h.values, h.store.put(ctx, key, r))
}

func (h *hiding) get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	body, length, err := h.store.get(ctx, key)
	return body, length, without(h.values, err)
}

func (h *hiding) objects(ctx context.Context, prefix string, from marker) ([]Object, position, error) {
	page, at, err := h.store.objects(ctx, prefix, from)
	return page, at, without(h.values, err)
}

func (h *hiding) versions(ctx context.Context, prefix string, from marker) ([]version, position, error) {
	page, at, err := h.store.versions(ctx, prefix, from)
	return page, at, without(h.values, err)
}

func (h *hiding) uploads(ctx context.Context, prefix string, from marker) ([]Upload, position, error) {
	page, at, err := h.store.uploads(ctx, prefix, from)
	return page, at, without(h.values, err)
}

func (h *hiding) keepsVersions(ctx context.Context) (bool, error) {
	keeps, err := h.store.keepsVersions(ctx)
	return keeps, without(h.values, err)
}

func (h *hiding) remove(ctx context.Context, objects []version) (int, error) {
	deleted, err := h.store.remove(ctx, objects)
	return deleted, without(h.values, err)
}

func (h *hiding) end(ctx context.Context, key, id string) error {
	return without(h.values, h.store.end(ctx, key, id))
}

func without(values *strings.Replacer, err error) error {
	if err == nil {
		return nil
	}
	// The fields of a refusal are read, and it is this call's own.
	if r, ok := errors.AsType[*Refused](err); ok {
		r.Code, r.Message, r.Err = values.Replace(r.Code), values.Replace(r.Message), without(values, r.Err)
	}
	return &hidden{error: err, values: values}
}

// hidden is a failure whose words hold no value of the Secret.
type hidden struct {
	error
	values *strings.Replacer
}

func (h *hidden) Error() string { return h.values.Replace(h.error.Error()) }
func (h *hidden) Unwrap() error { return h.error }
