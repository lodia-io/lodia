// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage_test

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	wordID = "0b8a5f0e-6d0e-4c53-9f6e-1f2d3c4b5a69"
	sum    = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
)

func TestAnEmptyFileIsNoWord(t *testing.T) {
	for _, file := range []string{"", "\n", " \t\r\n "} {
		if w, err := etcdpage.ReadWord([]byte(file)); w != nil || err != nil {
			t.Errorf("%q is read as the word %+v and the error %v, want neither", file, w, err)
		}
	}
}

func TestAWordReadsBackAsItWasWritten(t *testing.T) {
	for _, c := range []struct {
		name    string
		word    etcdpage.Word
		written string
	}{
		{
			"empty", etcdpage.Word{ID: wordID, From: etcdpage.FromEmpty},
			`{"id":"` + wordID + `","from":"empty"}`,
		},
		{
			"snapshot", etcdpage.Word{ID: wordID, From: etcdpage.FromSnapshot, Source: "a&b/<1>.db", SHA256: sum, GiveUp: new(etcdpage.ID(0xdff9075b40debe6)), Above: 9007199254740993, Go: true, Again: 2},
			`{"id":"` + wordID + `","from":"snapshot","source":"a&b/<1>.db","sha256":"` + sum + `","giveUp":"0dff9075b40debe6","above":9007199254740993,"go":true,"again":2}`,
		},
		{
			"member", etcdpage.Word{ID: wordID, From: etcdpage.FromMember, GiveUp: new(etcdpage.ID(0))},
			`{"id":"` + wordID + `","from":"member","giveUp":"0000000000000000"}`,
		},
		{
			"cluster", etcdpage.Word{ID: wordID, From: etcdpage.FromCluster, Source: "0dff9075b40debe6"},
			`{"id":"` + wordID + `","from":"cluster","source":"0dff9075b40debe6"}`,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			written, err := etcdpage.WriteWord(c.word)
			if err != nil {
				t.Fatal(err)
			}
			if string(written) != c.written {
				t.Errorf("the word is written as\n%s\nwant\n%s", written, c.written)
			}
			read, err := etcdpage.ReadWord(written)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(*read, c.word) {
				t.Errorf("the word is read as %+v, want %+v", *read, c.word)
			}
		})
	}
}

func TestAWordThatIsNotUnderstoodIsAnError(t *testing.T) {
	for _, c := range []struct {
		name, refused, says, taken string
	}{
		{"null", `null`, `one JSON object`, `{"id":"a","from":"empty"}`},
		{"an array", `[]`, `one JSON object`, `{"id":"a","from":"empty"}`},
		{"a string", `"x"`, `one JSON object`, `{"id":"a","from":"empty"}`},
		{"no JSON", `empty`, `byte 0: invalid character`, `{"id":"a","from":"empty"}`},
		{"a word cut short", `{"id":"a","from":"empty"`, `unexpected EOF`, `{"id":"a","from":"empty"}`},
		{"a second value", `{"id":"a","from":"empty"} {}`, `after top-level value`, `{"id":"a","from":"empty"}` + "\n"},
		{"an unknown field", `{"id":"a","from":"empty","gone":true}`, `"gone"`, `{"id":"a","from":"empty","go":true}`},
		{"a field in upper case", `{"id":"a","from":"empty","Go":true}`, `"Go"`, `{"id":"a","from":"empty","go":true}`},
		{"an unknown field that is null", `{"id":"a","from":"empty","gone":null}`, `"gone": unknown`, `{"id":"a","from":"empty"}`},
		{"a field twice", `{"id":"a","from":"member","above":1,"above":2}`, `"above" stands twice`, `{"id":"a","from":"member","above":1,"again":2}`},
		{"a number as a string", `{"id":"a","from":"member","above":"7"}`, `"above" has a value of another type`, `{"id":"a","from":"member","above":7}`},
		{"a fraction", `{"id":"a","from":"member","above":7.5}`, `"above" is not a whole number`, `{"id":"a","from":"member","above":7}`},
		{"a number too large", `{"id":"a","from":"member","above":9223372036854775808}`, `"above"`, `{"id":"a","from":"member","above":9223372036854775807}`},
		{"a boolean as a string", `{"id":"a","from":"empty","go":"true"}`, `"go"`, `{"id":"a","from":"empty","go":true}`},
		{"an id as a number", `{"id":7,"from":"empty"}`, `"id"`, `{"id":"7","from":"empty"}`},

		{"no id", `{"from":"empty"}`, `"id"`, `{"id":"a","from":"empty"}`},
		{"an id of 64", `{"id":"` + strings.Repeat("a", 64) + `","from":"empty"}`, `"id": "` + strings.Repeat("a", 64) + `" is not`, `{"id":"` + strings.Repeat("a", 63) + `","from":"empty"}`},
		{"an id of 65", `{"id":"` + strings.Repeat("a", 65) + `","from":"empty"}`, `"id": "` + strings.Repeat("a", 64) + `"… is not`, `{"id":"` + strings.Repeat("a", 63) + `","from":"empty"}`},
		{"an id in upper case", `{"id":"aBc","from":"empty"}`, `"id"`, `{"id":"abc","from":"empty"}`},
		{"an id with a dot", `{"id":"a.c","from":"empty"}`, `"id"`, `{"id":"a-c","from":"empty"}`},
		{"an id that begins with a hyphen", `{"id":"-a","from":"empty"}`, `"id"`, `{"id":"0a","from":"empty"}`},
		{"an id that ends with a hyphen", `{"id":"a-","from":"empty"}`, `"id"`, `{"id":"a0","from":"empty"}`},
		{"an id that ends with a line", `{"id":"a\n","from":"empty"}`, `"id"`, `{"id":"a","from":"empty"}`},

		{"no from", `{"id":"a"}`, `"from"`, `{"id":"a","from":"member"}`},
		{"an unknown from", `{"id":"a","from":"backup"}`, `"backup"`, `{"id":"a","from":"snapshot","source":"s"}`},
		{"snapshot without source", `{"id":"a","from":"snapshot"}`, `"source"`, `{"id":"a","from":"snapshot","source":"s"}`},
		{"cluster without source", `{"id":"a","from":"cluster"}`, `"source"`, `{"id":"a","from":"cluster","source":"0dff9075b40debe6"}`},
		{"empty with source", `{"id":"a","from":"empty","source":"s"}`, `"source"`, `{"id":"a","from":"empty"}`},
		{"member with source", `{"id":"a","from":"member","source":"s"}`, `"source"`, `{"id":"a","from":"member"}`},
		{"cluster with a source that is no ID", `{"id":"a","from":"cluster","source":"dff9075b40debe6"}`, `"source"`, `{"id":"a","from":"cluster","source":"0dff9075b40debe6"}`},

		{"a source of 1,025 bytes", `{"id":"a","from":"snapshot","source":"a` + strings.Repeat("é", 512) + `"}`, `"source"`, `{"id":"a","from":"snapshot","source":"` + strings.Repeat("é", 512) + `"}`},

		{"a sha256 of 63", `{"id":"a","from":"snapshot","source":"s","sha256":"` + sum[1:] + `"}`, `"sha256"`, `{"id":"a","from":"snapshot","source":"s","sha256":"` + sum + `"}`},
		{"a sha256 of 65", `{"id":"a","from":"snapshot","source":"s","sha256":"0` + sum + `"}`, `"sha256"`, `{"id":"a","from":"snapshot","source":"s","sha256":"` + sum + `"}`},
		{"a sha256 in upper case", `{"id":"a","from":"snapshot","source":"s","sha256":"` + strings.ToUpper(sum) + `"}`, `"sha256"`, `{"id":"a","from":"snapshot","source":"s","sha256":"` + sum + `"}`},
		{"a sha256 with a letter past f", `{"id":"a","from":"snapshot","source":"s","sha256":"g` + sum[1:] + `"}`, `"sha256"`, `{"id":"a","from":"snapshot","source":"s","sha256":"f` + sum[1:] + `"}`},

		{"a giveUp that is no ID", `{"id":"a","from":"member","giveUp":"dff9075b40debe6"}`, `"giveUp"`, `{"id":"a","from":"member","giveUp":"0dff9075b40debe6"}`},
		{"a negative above", `{"id":"a","from":"member","above":-1}`, `"above"`, `{"id":"a","from":"member","above":0}`},
		{"a negative again", `{"id":"a","from":"empty","again":-1}`, `"again"`, `{"id":"a","from":"empty","again":0}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if w, err := etcdpage.ReadWord([]byte(c.refused)); w != nil || err == nil || !strings.Contains(err.Error(), c.says) {
				t.Errorf("%s is read as the word %+v and the error %v, want an error that names %s", c.refused, w, err, c.says)
			}
			if w, err := etcdpage.ReadWord([]byte(c.taken)); w == nil || err != nil {
				t.Errorf("%s is read as the word %+v and the error %v, want a word", c.taken, w, err)
			}
		})
	}
}

func TestAnEmptyFieldIsNotTakenForAnAbsentOne(t *testing.T) {
	word := map[string]string{
		"id": `"a"`, "from": `"snapshot"`, "source": `"s"`, "sha256": `"` + sum + `"`,
		"giveUp": `"0dff9075b40debe6"`, "above": `7`, "go": `true`, "again": `1`,
	}
	if w, err := etcdpage.ReadWord(object(word)); w == nil || err != nil {
		t.Fatalf("%s is read as the word %+v and the error %v, want a word", object(word), w, err)
	}
	for name := range word {
		for _, value := range []string{`null`, `""`} {
			with := maps.Clone(word)
			with[name] = value
			if w, err := etcdpage.ReadWord(object(with)); w != nil || err == nil || !strings.Contains(err.Error(), `the field "`+name+`"`) {
				t.Errorf("%s is read as the word %+v and the error %v, want an error that names %q", object(with), w, err, name)
			}
		}
	}
}

func TestAFieldWithoutMeaningForTheKindIsRefusedWhateverItsValue(t *testing.T) {
	kinds := map[etcdpage.From]map[string]string{
		etcdpage.FromEmpty:    {"id": `"a"`, "from": `"empty"`},
		etcdpage.FromSnapshot: {"id": `"a"`, "from": `"snapshot"`, "source": `"s"`},
		etcdpage.FromMember:   {"id": `"a"`, "from": `"member"`},
		etcdpage.FromCluster:  {"id": `"a"`, "from": `"cluster"`, "source": `"0dff9075b40debe6"`},
	}
	for _, c := range []struct {
		field, value string
		beside       []etcdpage.From
	}{
		{"sha256", `"` + sum + `"`, []etcdpage.From{etcdpage.FromSnapshot}},
		{"giveUp", `"0000000000000000"`, []etcdpage.From{etcdpage.FromEmpty, etcdpage.FromSnapshot, etcdpage.FromMember}},
		{"above", `0`, []etcdpage.From{etcdpage.FromSnapshot, etcdpage.FromMember}},
		{"above", `7`, []etcdpage.From{etcdpage.FromSnapshot, etcdpage.FromMember}},
		{"go", `false`, []etcdpage.From{etcdpage.FromEmpty, etcdpage.FromSnapshot, etcdpage.FromMember}},
		{"go", `true`, []etcdpage.From{etcdpage.FromEmpty, etcdpage.FromSnapshot, etcdpage.FromMember}},
		{"again", `0`, []etcdpage.From{etcdpage.FromEmpty, etcdpage.FromSnapshot, etcdpage.FromMember, etcdpage.FromCluster}},
	} {
		for kind, word := range kinds {
			with := maps.Clone(word)
			with[c.field] = c.value
			w, err := etcdpage.ReadWord(object(with))
			if slices.Contains(c.beside, kind) {
				if w == nil || err != nil {
					t.Errorf("%s is read as the word %+v and the error %v, want a word", object(with), w, err)
				}
				continue
			}
			if w != nil || err == nil || !strings.Contains(err.Error(), `"`+c.field+`"`) || !strings.Contains(err.Error(), `"`+string(kind)+`"`) {
				t.Errorf("%s is read as the word %+v and the error %v, want an error that names %q and %q", object(with), w, err, c.field, kind)
			}
		}
	}
}

func TestTheErrorOfAWordCarriesItsID(t *testing.T) {
	for _, c := range []struct {
		name, refused, id string
	}{
		{"an unknown field", `{"id":"` + wordID + `","from":"empty","gone":true}`, wordID},
		{"an unknown from", `{"from":"backup","id":"` + wordID + `"}`, wordID},
		{"another field twice", `{"id":"a","from":"member","above":1,"above":2}`, "a"},
		{"the id twice", `{"id":"a","from":"empty","id":"b"}`, ""},
		{"an id that is not valid", `{"id":"A","from":"empty","gone":true}`, ""},
		{"an id as a number", `{"id":7,"from":"empty"}`, ""},
		{"no id", `{"from":"empty"}`, ""},
		{"an array", `[{"id":"a"}]`, ""},
		{"a word cut short", `{"id":"a","from":"empty"`, ""},
		{"a second value", `{"id":"a","from":"empty"} {}`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := etcdpage.ReadWord([]byte(c.refused))
			refused, ok := errors.AsType[*etcdpage.WordError](err)
			if !ok {
				t.Fatalf("%s gives the error %v, want a WordError", c.refused, err)
			}
			if refused.ID != c.id {
				t.Errorf("the error of %s carries the id %q, want %q", c.refused, refused.ID, c.id)
			}
		})
	}
}

func TestAnErrorQuotesAtMost64BytesOfAValue(t *testing.T) {
	long := strings.Repeat("€", 100)
	for _, refused := range []string{
		`{"id":"` + long + `","from":"empty"}`,
		`{"id":"a","from":"` + long + `"}`,
		`{"id":"a","from":"cluster","source":"` + long + `"}`,
		`{"id":"a","from":"snapshot","source":"s","sha256":"` + long + `"}`,
		`{"id":"a","from":"member","giveUp":"` + long + `"}`,
		`{"id":"a","from":"empty","` + long + `":1}`,
		`{"id":"a","from":"empty","` + long + `":1,"` + long + `":2}`,
	} {
		if _, err := etcdpage.ReadWord([]byte(refused)); err == nil || !strings.Contains(err.Error(), ` "`+strings.Repeat("€", 21)+`"…`) {
			t.Errorf("%s gives the error %v, want the 21 characters that 64 bytes hold, and a mark", refused, err)
		}
	}
}

func TestAWordThatWouldBeRefusedIsNotWritten(t *testing.T) {
	for _, c := range []struct {
		name string
		word etcdpage.Word
		says string
	}{
		{"empty with above", etcdpage.Word{ID: "a", From: etcdpage.FromEmpty, Above: 7}, `"above"`},
		{"snapshot without source", etcdpage.Word{ID: "a", From: etcdpage.FromSnapshot}, `"source"`},
		{"snapshot with a source that is no UTF-8", etcdpage.Word{ID: "a", From: etcdpage.FromSnapshot, Source: "s\xff"}, `"source"`},
		{"member with a sha256", etcdpage.Word{ID: "a", From: etcdpage.FromMember, SHA256: sum}, `"sha256"`},
		{"cluster with go", etcdpage.Word{ID: "a", From: etcdpage.FromCluster, Source: "0dff9075b40debe6", Go: true}, `"go"`},
		{"no id", etcdpage.Word{From: etcdpage.FromEmpty}, `"id"`},
		{"no from", etcdpage.Word{ID: "a"}, `"from"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if written, err := etcdpage.WriteWord(c.word); written != nil || err == nil || !strings.Contains(err.Error(), c.says) {
				t.Errorf("%+v is written as %s with the error %v, want an error that names %s", c.word, written, err, c.says)
			}
		})
	}
}

func object(fields map[string]string) []byte {
	members := make([]string, 0, len(fields))
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		members = append(members, `"`+name+`":`+fields[name])
	}
	return []byte("{" + strings.Join(members, ",") + "}")
}

func TestEachWordHasATokenOfItsOwn(t *testing.T) {
	if got := (etcdpage.Word{ID: wordID}).Token("7c1e6a52"); got != "7c1e6a52-"+wordID {
		t.Errorf("the token is %q, want the ControlPlane's UID, a hyphen and the word's id", got)
	}
}
