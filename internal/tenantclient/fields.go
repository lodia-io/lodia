// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient

import (
	"strings"

	"go.lodia.io/lodia/internal/jsonscan"
)

// The administrator of a tenant can have any server answer, so the raw size of
// a string is checked before it is decoded. It counts the bytes between the
// quotes, where a character may be escaped as \uXXXX, six bytes.
const (
	MaxName = 253
	// A name of MaxName bytes with every character escaped has 1,518.
	MaxNameRaw = 2048
	// A resourceVersion is a revision of at most 19 digits.
	MaxVersionRaw = 64
	// LoadBalancer with every character escaped, the longest word that a field
	// with this bound is compared with.
	MaxWordRaw = 72
	// RequestEntityTooLarge with every character escaped, the longest reason that
	// apierrors compares with. A cause's is compared with NamespaceTerminating,
	// which is shorter.
	MaxReasonRaw = 126
	// An int32 has at most 11 bytes.
	MaxNumberRaw = 11
	// A longer message is cut, and fails no read.
	MaxMessage = 1024
)

// Cut keeps one byte past most, by which the caller sees that s was too long. A
// slice of s would hold all of s in memory.
func Cut(s string, most int) string {
	return strings.Clone(s[:min(len(s), most+1)])
}

func ObjectName(field string, value []byte) (string, error) {
	s, err := jsonscan.Text(field, value, MaxNameRaw)
	return Cut(s, MaxName), err
}

type Array[T any] struct {
	Items []T
	// Over says that the array had more elements, which were not decoded.
	Over bool
}

func ArrayOf[T any](field string, data []byte, most int, element func([]byte) (T, error)) (Array[T], error) {
	var a Array[T]
	switch {
	case jsonscan.Null(data):
		return a, nil
	case data[0] != '[':
		return a, jsonscan.NotA(field, "an array")
	}
	for value := range jsonscan.Elements(data) {
		if len(a.Items) == most {
			a.Over = true
			return a, nil
		}
		item, err := element(value)
		if err != nil {
			return a, err
		}
		a.Items = append(a.Items, item)
	}
	return a, nil
}
