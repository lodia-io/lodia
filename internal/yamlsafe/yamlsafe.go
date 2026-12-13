// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package yamlsafe writes text that a server-side apply carries unchanged. The
// API server reads an apply as YAML
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go#L683-L684).
// That reader refuses U+007F to U+009F, U+FFFE and U+FFFF, but for U+0085,
// which it takes for a line break
// (https://github.com/yaml/go-yaml/blob/v2.4.4/readerc.go#L342-L358).
// encoding/json leaves all of them raw in a string.
package yamlsafe

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

func JSON(v any) ([]byte, error) {
	var b bytes.Buffer
	encoder := json.NewEncoder(&b)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return []byte(String(strings.TrimSuffix(b.String(), "\n"))), nil
}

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

// Within is String cut to n characters, before an escape that would cross them.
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
