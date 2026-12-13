// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.lodia.io/lodia/internal/jsonscan"
)

// Raw bytes, as the bounds in tenantclient's fields.go.
const (
	// A time with microseconds and an offset has 32.
	maxTimeRaw = 64
	// A holderIdentity is a name, an underscore and a UUID, at most 290.
	maxHolderRaw = 512
	// Every character may be escaped.
	maxKubeletRaw = 6 * maxKubeletVersion
)

func optionalText(field string, value []byte, most int) (*string, error) {
	if jsonscan.Null(value) {
		return nil, nil
	}
	s, err := jsonscan.Text(field, value, most)
	return &s, err
}

// timeOf stands in for the UnmarshalJSON of metav1.Time and metav1.MicroTime,
// which hand any token, an object included, to encoding/json.
func timeOf(field string, value []byte, layout string) (time.Time, error) {
	switch {
	case jsonscan.Null(value):
		return time.Time{}, nil
	case value[0] != '"':
		return time.Time{}, jsonscan.NotA(field, "a time")
	}
	text, err := jsonscan.Text(field, value, maxTimeRaw)
	if err != nil {
		return time.Time{}, err
	}
	t, err := time.Parse(layout, text)
	if err != nil {
		return time.Time{}, jsonscan.NotA(field, "a time")
	}
	return t.Local(), nil
}

func optionalMicroTime(field string, value []byte) (*metav1.MicroTime, error) {
	if jsonscan.Null(value) {
		return nil, nil
	}
	t, err := timeOf(field, value, metav1.RFC3339Micro)
	return &metav1.MicroTime{Time: t}, err
}

// present says that a field is there and not null, and keeps nothing of it.
type present bool

func (p *present) set(value []byte) {
	*p = present(!jsonscan.Null(value))
}
