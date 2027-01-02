// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import (
	"context"
	"errors"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// hiding is every store that this package hands out: it takes the values of the Secret out of a failure, in whichever words the store quotes them.
type hiding struct {
	store  backend
	values pattern
}

// pattern finds the values, and is empty where there is none.
type pattern string

// space is what strings.Fields parts by, as it stands or as strconv.Quote writes it.
const space = `(?:[\s\v\x{85}\p{Z}]|\\[tnvfr]|\\u[0-9a-f]{4})+`

func hide(store backend, secrets []string) *hiding {
	var values []string
	for _, secret := range secrets {
		// A store may quote a value with other white space: on one line, or with an LF for a CRLF, as XML has it.
		if fields := strings.Fields(secret); len(fields) > 0 {
			for i, field := range fields {
				quoted := strconv.Quote(string([]rune(field)))
				fields[i] = "(?:" + literal(quoted[1:len(quoted)-1]) + "|" + literal(field) + ")"
			}
			values = append(values, strings.Join(fields, space))
		}
	}
	return &hiding{store: store, values: pattern(strings.Join(values, "|"))}
}

// literal is a pattern of text, which may hold bytes that are no UTF-8: a pattern takes none, and finds each by U+FFFD.
func literal(text string) string { return regexp.QuoteMeta(string([]rune(text))) }

// outOf takes the values out of the words of err, and leaves its codes as the store gave them, since decisions are made by them.
func (p pattern) outOf(words string, err error) string {
	if p == "" {
		return words
	}
	all, kept := string(p), codes(err)
	for i, code := range kept {
		kept[i] = code + ": "
		all = literal(kept[i]) + "|" + all
	}
	return regexp.MustCompile(all).ReplaceAllStringFunc(words, func(found string) string {
		if slices.Contains(kept, found) {
			return found
		}
		return "…"
	})
}

func codes(err error) []string {
	var all []string
	if u, ok := errors.AsType[*unended](err); ok {
		all = codes(u.why)
	}
	if r, ok := errors.AsType[*Refused](err); ok {
		all = append(all, r.Code)
	}
	if api, ok := errors.AsType[apiError](err); ok {
		all = append(all, api.ErrorCode())
	}
	return all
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

func without(values pattern, err error) error {
	if err == nil {
		return nil
	}
	// The fields of a refusal are read, and it is this call's own.
	if r, ok := errors.AsType[*Refused](err); ok {
		r.Message, r.Err = values.outOf(r.Message, nil), without(values, r.Err)
	}
	return &hidden{error: err, values: values}
}

// hidden is a failure whose words hold no value of the Secret.
type hidden struct {
	error
	values pattern
}

func (h *hidden) Error() string { return h.values.outOf(h.error.Error(), h.error) }
func (h *hidden) Unwrap() error { return h.error }
