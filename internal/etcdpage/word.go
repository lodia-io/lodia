// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
)

const maxSource = 1024

var (
	wordID = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	digest = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type From string

const (
	FromEmpty    From = "empty"
	FromSnapshot From = "snapshot"
	FromMember   From = "member"
	FromCluster  From = "cluster"
)

// Word is the operator's permission for one member to begin without data.
type Word struct {
	ID   string `json:"id"`
	From From   `json:"from"`
	// Source is an object's key for FromSnapshot, and the ID of the learner that the member becomes for FromCluster.
	Source string `json:"source,omitzero"`
	SHA256 string `json:"sha256,omitzero"`
	GiveUp *ID    `json:"giveUp,omitzero"`
	// Above is the highest revision that the cluster given up is known to have given out.
	Above int64 `json:"above,omitzero"`
	// Go lets the member start what it has tried.
	Go bool `json:"go,omitzero"`
	// Again counts the rewrites of the same word, so that each changes the pod.
	Again int `json:"again,omitzero"`
}

// Token is etcd's --initial-cluster-token for the cluster that the word starts.
func (w Word) Token(controlPlaneUID string) string {
	return controlPlaneUID + "-" + w.ID
}

// WordError says why a word is refused, and its ID is empty where the text holds no valid one.
type WordError struct {
	ID  string
	err error
}

func (e *WordError) Error() string {
	return e.err.Error()
}

// ReadWord reads the bytes of a word's file, and nil without an error is no word.
// Each of its errors is a *WordError.
func ReadWord(raw []byte) (*Word, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	w, err := readWord(raw)
	if err != nil {
		return nil, &WordError{ID: readableID(raw), err: err}
	}
	return w, nil
}

// WriteWord refuses each word that ReadWord would refuse.
func WriteWord(w Word) ([]byte, error) {
	raw, err := json.Marshal(w)
	if err != nil {
		return nil, fieldError(err)
	}
	if _, err := ReadWord(raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func readWord(raw []byte) (*Word, error) {
	var fields map[string]jsontext.Value
	err := json.Unmarshal(raw, &fields)
	if _, other := errors.AsType[*json.SemanticError](err); other || err == nil && fields == nil {
		return nil, errors.New("a word is one JSON object")
	}
	if err != nil {
		return nil, fieldError(err)
	}
	var w Word
	if err := json.Unmarshal(raw, &w, json.RejectUnknownMembers(true)); err != nil {
		return nil, fieldError(err)
	}
	// Decoded, an empty value is the same as a field that is not there.
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if value := string(fields[name]); value == `null` || value == `""` {
			return nil, fmt.Errorf("the field %q is empty", name)
		}
	}
	if err := w.check(fields); err != nil {
		return nil, err
	}
	return &w, nil
}

// readableID finds the id also in an object that has another field twice, and none where the id itself stands twice.
func readableID(raw []byte) string {
	var ids []string
	each := json.UnmarshalFunc(func(value []byte, _ *string) error {
		id, err := jsontext.AppendUnquote(nil, value)
		ids = append(ids, string(id))
		return err
	})
	var w struct {
		ID string `json:"id"`
	}
	err := json.Unmarshal(raw, &w, jsontext.AllowDuplicateNames(true), json.WithUnmarshalers(each))
	if err != nil || len(ids) != 1 || !wordID.MatchString(ids[0]) {
		return ""
	}
	return ids[0]
}

// fieldError passes on the library's cause alone: its whole text quotes a name in full, and differs from one process to the next
// (https://github.com/golang/go/blob/go1.27.5/src/encoding/json/v2/errors.go#L349-L360).
func fieldError(err error) error {
	var field jsontext.Pointer
	if text, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		if text.JSONPointer == "" {
			return fmt.Errorf("byte %d: %w", text.ByteOffset, text.Err)
		}
		field, err = text.JSONPointer, text.Err
	} else if wrong, ok := errors.AsType[*json.SemanticError](err); ok {
		field, err = wrong.JSONPointer, wrong.Err
	}
	name := quote(field.LastToken())
	switch {
	case err == nil:
		return fmt.Errorf("the field %s has a value of another type", name)
	case errors.Is(err, jsontext.ErrDuplicateName):
		return fmt.Errorf("the field %s stands twice", name)
	case errors.Is(err, strconv.ErrSyntax):
		return fmt.Errorf("the field %s is not a whole number in digits", name)
	default:
		return fmt.Errorf("the field %s: %w", name, err)
	}
}

var meaningless = map[From][]string{
	FromEmpty:    {"source", "sha256", "above"},
	FromSnapshot: nil,
	FromMember:   {"source", "sha256"},
	FromCluster:  {"sha256", "giveUp", "above", "go"},
}

func (w Word) check(fields map[string]jsontext.Value) error {
	if !wordID.MatchString(w.ID) {
		return fmt.Errorf(`the field "id": %s is not 1 to 63 lower-case letters, digits and hyphens with a letter or a digit at both ends`, quote(w.ID))
	}
	without, known := meaningless[w.From]
	if !known {
		return fmt.Errorf(`the field "from": %s is none of %q, %q, %q and %q`, quote(string(w.From)), FromEmpty, FromSnapshot, FromMember, FromCluster)
	}
	for _, name := range without {
		if _, stands := fields[name]; stands {
			return fmt.Errorf(`the field %q has no meaning beside "from": %q`, name, w.From)
		}
	}
	switch {
	case w.Source == "" && (w.From == FromSnapshot || w.From == FromCluster):
		return fmt.Errorf(`the field "source" is missing beside "from": %q`, w.From)
	case len(w.Source) > maxSource:
		return fmt.Errorf(`the field "source" has %d bytes, and %d are the most`, len(w.Source), maxSource)
	case w.SHA256 != "" && !digest.MatchString(w.SHA256):
		return fmt.Errorf(`the field "sha256": %s is not 64 lower-case hex digits`, quote(w.SHA256))
	case w.Above < 0:
		return fmt.Errorf(`the field "above": %d is negative`, w.Above)
	case w.Again < 0:
		return fmt.Errorf(`the field "again": %d is negative`, w.Again)
	}
	if w.From == FromCluster {
		if _, err := ParseID(w.Source); err != nil {
			return fmt.Errorf(`the field "source": %w`, err)
		}
	}
	return nil
}
