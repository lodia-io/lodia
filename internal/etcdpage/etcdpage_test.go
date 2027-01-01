// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage_test

import (
	"encoding/json"
	"math"
	"testing"

	"go.lodia.io/lodia/internal/etcdpage"
)

func TestAnIDReadsBackAsItWasWritten(t *testing.T) {
	for id, text := range map[etcdpage.ID]string{
		0:                  "0000000000000000",
		0xdff9075b40debe6:  "0dff9075b40debe6",
		math.MaxUint64:     "ffffffffffffffff",
		0x8e9e05c52164694d: "8e9e05c52164694d",
	} {
		if id.String() != text {
			t.Errorf("the ID %d is the text %q, want %q", uint64(id), id.String(), text)
		}
		written, err := json.Marshal(id)
		if err != nil {
			t.Fatal(err)
		}
		if string(written) != `"`+text+`"` {
			t.Errorf("the ID %s is written as %s", text, written)
		}
		var read etcdpage.ID
		if err := json.Unmarshal(written, &read); err != nil || read != id {
			t.Errorf("%s is read as %s: %v", written, read, err)
		}
	}
}

func TestAnIDOfAnotherFormIsRefused(t *testing.T) {
	for _, text := range []string{
		``,
		`dff9075b40debe6`,
		`00dff9075b40debe6`,
		`0Dff9075b40debe6`,
		`0x0dff9075b40debe6`,
		`0xff9075b40debe6`,
		`0dff9075b40debeg`,
		`0dff9075b40debe `,
	} {
		if id, err := etcdpage.ParseID(text); err == nil {
			t.Errorf("%q is taken for the ID %s", text, id)
		}
		var id etcdpage.ID
		if err := json.Unmarshal([]byte(`"`+text+`"`), &id); err == nil {
			t.Errorf("%q is read from JSON as the ID %s", text, id)
		}
	}
}
