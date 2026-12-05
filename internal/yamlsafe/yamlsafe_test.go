// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package yamlsafe_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"unicode/utf8"

	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"go.lodia.io/lodia/internal/yamlsafe"
)

func TestEveryRuneAnApplysReaderRefusesOrChangesIsEscapedAndNoOther(t *testing.T) {
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		in := "a" + string(r) + "b"
		raw, err := json.Marshal(map[string]string{"k": in})
		if err != nil {
			t.Fatal(err)
		}
		read := map[string]any{}
		harmed := utilyaml.Unmarshal(raw, &read) != nil || read["k"] != in

		got := yamlsafe.String(in)
		escaped := got != in
		if escaped != harmed {
			t.Errorf("U+%04X: escaped %t, but an apply's reader harms it raw: %t", r, escaped, harmed)
		}
		if escaped && got != fmt.Sprintf(`a\u%04xb`, r) {
			t.Errorf("U+%04X is written as %q", r, got)
		}

		file, err := yamlsafe.JSON(map[string]string{"k": in})
		if err != nil {
			t.Fatal(err)
		}
		back := map[string]any{}
		if err := utilyaml.Unmarshal(file, &back); err != nil || back["k"] != in {
			t.Errorf("U+%04X: %s reads back through an apply's reader as %q, %v", r, file, back["k"], err)
		}
	}
}

func TestTheFileIsCompactJSONWithoutHTMLEscapes(t *testing.T) {
	got, err := yamlsafe.JSON(map[string]any{"a": "<&>", "b": []string{"é", "\u0085"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"a":"<&>","b":["é","\u0085"]}`; string(got) != want {
		t.Errorf("the file is %s, want %s", got, want)
	}
}
