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
)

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

// ReadWord reads the bytes of a word's file, and nil without an error is no word.
func ReadWord(raw []byte) (*Word, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	var fields map[string]jsontext.Value
	err := json.Unmarshal(raw, &fields)
	if _, other := errors.AsType[*json.SemanticError](err); other || err == nil && fields == nil {
		return nil, errors.New("a word is one JSON object")
	}
	if err != nil {
		return nil, err
	}
	// Decoded, an empty value would be the same as a field that is not there.
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if value := string(fields[name]); value == `null` || value == `""` {
			return nil, fmt.Errorf("the field %q is empty", name)
		}
	}
	var w Word
	if err := json.Unmarshal(raw, &w, json.RejectUnknownMembers(true)); err != nil {
		return nil, fieldError(err)
	}
	if err := w.check(); err != nil {
		return nil, err
	}
	return &w, nil
}

// fieldError leaves out the library's own text, which differs from one process to the next
// (https://github.com/golang/go/blob/go1.27.5/src/encoding/json/v2/errors.go#L349-L360).
func fieldError(err error) error {
	wrong, ok := errors.AsType[*json.SemanticError](err)
	switch {
	case !ok:
		return err
	case wrong.Err == nil:
		return fmt.Errorf("the field %q has a value of another type", wrong.JSONPointer.LastToken())
	default:
		return fmt.Errorf("the field %q: %w", wrong.JSONPointer.LastToken(), wrong.Err)
	}
}

func (w Word) check() error {
	sourced := w.From == FromSnapshot || w.From == FromCluster
	switch {
	case !wordID.MatchString(w.ID):
		return fmt.Errorf(`the field "id": %q is not 1 to 63 lower-case letters, digits and hyphens with a letter or a digit at both ends`, w.ID)
	case !sourced && w.From != FromEmpty && w.From != FromMember:
		return fmt.Errorf(`the field "from": %q is none of %q, %q, %q and %q`, w.From, FromEmpty, FromSnapshot, FromMember, FromCluster)
	case sourced && w.Source == "":
		return fmt.Errorf(`the field "source" is missing beside "from": %q`, w.From)
	case !sourced && w.Source != "":
		return fmt.Errorf(`the field "source" stands beside "from": %q`, w.From)
	case w.SHA256 != "" && w.From != FromSnapshot:
		return fmt.Errorf(`the field "sha256" stands beside "from": %q`, w.From)
	case w.SHA256 != "" && !digest.MatchString(w.SHA256):
		return fmt.Errorf(`the field "sha256": %q is not 64 lower-case hex digits`, w.SHA256)
	case w.Above < 0:
		return fmt.Errorf(`the field "above": %d is negative`, w.Above)
	case w.Again < 0:
		return fmt.Errorf(`the field "again": %d is negative`, w.Again)
	case w.Go && w.From == FromCluster:
		return fmt.Errorf(`the field "go" stands beside "from": %q`, w.From)
	}
	if w.From == FromCluster {
		if _, err := ParseID(w.Source); err != nil {
			return fmt.Errorf(`the field "source": %w`, err)
		}
	}
	return nil
}
