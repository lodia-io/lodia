// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package jsonscan reads single fields of a JSON document that a hostile server sent.
// With encoding/json it can take many times its size in memory: each empty object of an array becomes a struct, and each invalid byte of a string three.
// Here a value is a slice of the document, and a scalar is decoded only within the bound that the caller names.
//
// A function may panic on a document for which json.Valid is false.
package jsonscan

import (
	"bytes"
	"encoding/json"
	"errors"
	"iter"
	"strconv"
	"strings"
	"unicode/utf8"
)

// MaxKey bounds a key with an escape, which has to be decoded to be compared.
// A longer one names no field that a caller reads.
const MaxKey = 256

// TooLong says nothing of the value, which a hostile server chose.
type TooLong struct {
	Field string
	Most  int
}

func (e *TooLong) Error() string {
	return e.Field + " is longer than " + strconv.Itoa(e.Most) + " bytes"
}

func NotA(field, kind string) error {
	return errors.New(field + " is not " + kind)
}

func Null(value []byte) bool {
	return string(value) == "null"
}

func Within(value []byte, most int) bool {
	if value[0] == '"' {
		return len(value)-2 <= most
	}
	return len(value) <= most
}

func Text(field string, value []byte, most int) (string, error) {
	switch {
	case Null(value):
		return "", nil
	case value[0] != '"':
		return "", NotA(field, "a string")
	case !Within(value, most):
		return "", &TooLong{field, most}
	}
	var s string
	if err := json.Unmarshal(value, &s); err != nil {
		return "", NotA(field, "a string")
	}
	return s, nil
}

// Head is Text for a string of which the caller keeps the first most bytes.
func Head(field string, value []byte, most int) (string, error) {
	switch {
	case Null(value):
		return "", nil
	case value[0] != '"':
		return "", NotA(field, "a string")
	}
	raw := value[1 : len(value)-1]
	end := 0
	// Each token, a byte or an escape, decodes to one byte at least.
	// The few more keep a rune or an escaped pair that this cut splits past the end of what is returned.
	for tokens := 0; end < len(raw) && tokens < most+utf8.UTFMax; tokens++ {
		switch {
		case raw[end] != '\\':
			end++
		case raw[end+1] == 'u':
			end += 6
		default:
			end += 2
		}
	}
	var s string
	if err := json.Unmarshal(append(append([]byte{'"'}, raw[:end]...), '"'), &s); err != nil {
		return "", NotA(field, "a string")
	}
	if len(s) <= most {
		return s, nil
	}
	cut := most
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.Clone(s[:cut]), nil
}

// Word is Text for a field that the caller only compares with words: a longer string is none of them, and no error.
func Word(field string, value []byte, most int) (string, error) {
	if value[0] == '"' && !Within(value, most) {
		return "", nil
	}
	return Text(field, value, most)
}

func Integer(field string, value []byte, most int) (*int32, error) {
	switch {
	case Null(value):
		return nil, nil
	case !Within(value, most):
		return nil, &TooLong{field, most}
	}
	n, err := strconv.ParseInt(string(value), 10, 32)
	if err != nil {
		return nil, NotA(field, "an integer")
	}
	return new(int32(n)), nil
}

func Boolean(field string, value []byte) (*bool, error) {
	switch string(value) {
	case "null":
		return nil, nil
	case "true":
		return new(true), nil
	case "false":
		return new(false), nil
	}
	return nil, NotA(field, "a boolean")
}

// Walk visits the members of an object.
// A json.Decoder would copy each value into a buffer of its own, and a value may be most of the document.
// A jsontext.Decoder would not, but one for each object of a hostile list is a hundred times the list in garbage, and a pool of them is several times slower.
func Walk(field string, data []byte, visit func(key, value []byte) error) error {
	switch {
	case Null(data):
		return nil
	case data[0] != '{':
		return NotA(field, "an object")
	}
	i := skipSpace(data, 1)
	for data[i] != '}' {
		keyEnd := endOfString(data, i)
		key, named := keyOf(data[i:keyEnd])
		i = skipSpace(data, skipSpace(data, keyEnd)+1)
		end := endOfValue(data, i)
		if named {
			if err := visit(key, data[i:end]); err != nil {
				return err
			}
		}
		i = skipSpace(data, end)
		if data[i] == ',' {
			i = skipSpace(data, i+1)
		}
	}
	return nil
}

func keyOf(token []byte) ([]byte, bool) {
	raw := token[1 : len(token)-1]
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw, true
	}
	var key string
	if len(raw) > MaxKey || json.Unmarshal(token, &key) != nil {
		return nil, false
	}
	return []byte(key), true
}

func Elements(array []byte) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		i := skipSpace(array, 1)
		for array[i] != ']' {
			end := endOfValue(array, i)
			if !yield(array[i:end]) {
				return
			}
			i = skipSpace(array, end)
			if array[i] == ',' {
				i = skipSpace(array, i+1)
			}
		}
	}
}

func skipSpace(data []byte, i int) int {
	for data[i] == ' ' || data[i] == '\t' || data[i] == '\n' || data[i] == '\r' {
		i++
	}
	return i
}

func endOfValue(data []byte, i int) int {
	switch data[i] {
	case '"':
		return endOfString(data, i)
	case '{', '[':
		for depth := 0; ; i++ {
			switch data[i] {
			case '"':
				i = endOfString(data, i) - 1
			case '{', '[':
				depth++
			case '}', ']':
				if depth--; depth == 0 {
					return i + 1
				}
			}
		}
	}
	for data[i] != ',' && data[i] != ']' && data[i] != '}' && data[i] != ' ' && data[i] != '\t' && data[i] != '\n' && data[i] != '\r' {
		i++
	}
	return i
}

func endOfString(data []byte, i int) int {
	for i++; data[i] != '"'; i++ {
		if data[i] == '\\' {
			i++
		}
	}
	return i + 1
}
