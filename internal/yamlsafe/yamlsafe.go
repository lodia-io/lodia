// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package yamlsafe writes text that a server-side apply carries unchanged.
// The API server decodes an apply's body as YAML
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go#L683-L684),
// whose reader refuses U+007F to U+009F but U+0085, which it reads as a line
// break, and U+FFFE and U+FFFF
// (https://github.com/yaml/go-yaml/blob/v2.4.4/readerc.go#L342-L358), all of
// which encoding/json leaves raw in a string.
package yamlsafe

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// JSON is v as encoding/json writes it, without HTML escapes, each rune an
// apply's reader refuses or changes written as a \uXXXX escape.
func JSON(v any) ([]byte, error) {
	var b bytes.Buffer
	encoder := json.NewEncoder(&b)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return []byte(String(strings.TrimSuffix(b.String(), "\n"))), nil
}

// String is s with each rune an apply's reader refuses or changes written as
// the six characters of a \uXXXX escape.
func String(s string) string {
	if strings.IndexFunc(s, unsafe) < 0 {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		if unsafe(r) {
			fmt.Fprintf(&b, `\u%04x`, r)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// Within is String(s) cut before the rune or the escape that would take it
// past n characters, so that no escape is cut.
func Within(s string, n int) string {
	escaped := String(s)
	if utf8.RuneCountInString(escaped) <= n {
		return escaped
	}
	var b strings.Builder
	for _, r := range s {
		width := 1
		if unsafe(r) {
			width = len(`\u0000`)
		}
		if width > n {
			break
		}
		n -= width
		if unsafe(r) {
			fmt.Fprintf(&b, `\u%04x`, r)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func unsafe(r rune) bool {
	return r >= 0x7f && r <= 0x9f || r == 0xfffe || r == 0xffff
}
