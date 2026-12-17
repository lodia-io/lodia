// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package docs holds the pages of docs/, the decisions included, and the
// comments of the code to a length that a person reads.
package docs

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const (
	maxSentence  = 30
	maxPage      = 700
	maxReference = 2000

	// assumptions is a list to look things up in, beside the decisions.
	assumptions = "decisions/etcd-druid-assumptions.md"
	gates       = "../test/e2e/README.md"
)

var (
	link     = regexp.MustCompile(`!?\[([^\]]*)\]\([^)]*\)`)
	code     = regexp.MustCompile("`[^`]*`")
	comment  = regexp.MustCompile(`(?s)<!--.*?-->`)
	front    = regexp.MustCompile(`(?s)\A---\n.*?\n---\n`)
	word     = regexp.MustCompile(`[\pL\pN]`)
	sentence = regexp.MustCompile("[.!?:]\\*{0,2}\\s+(?:[\\p{Lu}`*])")
)

func TestAPageIsShortEnoughToRead(t *testing.T) {
	held := pages(t)
	held[gates] = read(t, "docs", gates)
	for name, page := range held {
		limit := maxPage
		if strings.HasPrefix(name, "reference/") || name == assumptions || name == gates {
			limit = maxReference
		}
		words := 0
		for _, s := range sentences(page) {
			n := count(s)
			words += n
			if n > maxSentence {
				t.Errorf("docs/%s: a sentence of %d words, at most %d: %s", name, n, maxSentence, s)
			}
		}
		if words > limit {
			t.Errorf("docs/%s has %d words, at most %d: split it, or take out what its reader does not need", name, words, limit)
		}
	}
}

// pages are the pages that a person writes, by their path in docs/.
func pages(t *testing.T) map[string]string {
	t.Helper()
	root := filepath.Join("..", "..", "docs")
	out := map[string]string{}
	err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, file)
		if err != nil {
			return err
		}
		name = filepath.ToSlash(name)
		if entry.IsDir() || filepath.Ext(name) != ".md" || name == "reference/api.md" {
			return nil
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		out[name] = string(raw)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatal("docs/ has no page")
	}
	return out
}

// sentences are the page's prose without its front matter and code blocks, one
// sentence, list item or table cell each.
func sentences(page string) []string {
	var out []string
	fenced := false
	for line := range strings.Lines(comment.ReplaceAllString(front.ReplaceAllString(page, ""), "")) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
			continue
		}
		if fenced {
			continue
		}
		line = code.ReplaceAllString(link.ReplaceAllString(line, "$1"), "`x`")
		cells := []string{line}
		if strings.HasPrefix(line, "|") {
			cells = strings.Split(strings.Trim(line, "|"), "|")
		}
		for _, cell := range cells {
			for {
				at := sentence.FindStringIndex(cell)
				if at == nil {
					break
				}
				out = append(out, cell[:at[1]-1])
				cell = cell[at[1]-1:]
			}
			out = append(out, cell)
		}
	}
	return out
}

func count(s string) int {
	n := 0
	for field := range strings.FieldsSeq(s) {
		if word.MatchString(field) {
			n++
		}
	}
	return n
}

func TestSentencesAreCountedAsAPersonReadsThem(t *testing.T) {
	for _, c := range []struct {
		name, page string
		want       []int
	}{
		{"two on a line", "One two. Three four five.\n", []int{2, 3}},
		{"a link counts its text", "See [the guide](a/very/long/address.md#anchor) now.\n", []int{4}},
		{"code counts as a word", "Set `spec.version` to `v1.37.4` there.\n", []int{5}},
		{"a block of code does not count", "Run:\n\n```sh\na b c d\n```\n\nDone.\n", []int{1, 1}},
		{"each cell is its own", "| one two | three |\n| --- | --- |\n", []int{2, 1}},
		{"a comment does not count", "<!-- one\ntwo -->\nThree.\n", []int{1}},
		{"the front matter does not count", "---\ndescription: \"One two.\"\n---\n\nThree.\n", []int{1}},
		{"a version does not end a sentence", "Version 1.37 is out.\n", []int{4}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var got []int
			for _, s := range sentences(c.page) {
				if n := count(s); n > 0 {
					got = append(got, n)
				}
			}
			if len(got) != len(c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("got %v, want %v", got, c.want)
				}
			}
		})
	}
}
