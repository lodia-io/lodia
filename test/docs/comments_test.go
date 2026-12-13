// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package docs

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const maxComment = 80

var (
	address   = regexp.MustCompile(`\(?https?://[^\s,)]+[,)]?`)
	directive = regexp.MustCompile(`^//(go:|nolint|\s*\+|\s*@todo|\s*Copyright |\s*SPDX-)`)
	stop      = regexp.MustCompile(`[.!?]\s+`)
	ended     = regexp.MustCompile(`[.!?:]["')]*$`)
	apart     = regexp.MustCompile(`^//(\s*$|\t|   | - | \d+\. | \()`)
)

func TestACommentIsShortEnoughToRead(t *testing.T) {
	for at, group := range commentsOfTheCode(t) {
		if strings.HasPrefix(at, "api/v1alpha1/") {
			continue
		}
		words := 0
		for _, n := range sentencesOf(group) {
			words += n
			if n > maxSentence {
				t.Errorf("%s: a sentence of %d words, at most %d: %s", at, n, maxSentence, prose(group))
			}
		}
		if words > maxComment {
			t.Errorf("%s: a comment of %d words, at most %d: say what the code does not, at the line that it is about", at, words, maxComment)
		}
	}
}

func TestACommentBreaksOnlyBetweenSentences(t *testing.T) {
	for at, group := range commentsOfTheCode(t) {
		if line := broken(group); line != "" {
			t.Errorf("%s: %q ends inside a sentence: a sentence stands on one line, and short ones share it", at, line)
		}
	}
}

// commentsOfTheCode are the comments of the Go files, by file and line, but for those of tests and of generated files.
func commentsOfTheCode(t *testing.T) map[string]*ast.CommentGroup {
	t.Helper()
	root := filepath.Join("..", "..")
	out := map[string]*ast.CommentGroup{}
	err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, file)
		if err != nil {
			return err
		}
		name = filepath.ToSlash(name)
		switch {
		case entry.IsDir() && (name == ".git" || name == "work"):
			return filepath.SkipDir
		case entry.IsDir() || filepath.Ext(name) != ".go" || strings.HasSuffix(name, "_test.go"):
			return nil
		}
		fset := token.NewFileSet()
		parsed, err := parser.ParseFile(fset, file, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil || ast.IsGenerated(parsed) {
			return err
		}
		for _, group := range parsed.Comments {
			out[fmt.Sprintf("%s:%d", name, fset.Position(group.Pos()).Line)] = group
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatal("the code has no comment")
	}
	return out
}

// prose is a comment on one line, without directives, @todo lines and links.
func prose(group *ast.CommentGroup) string {
	var out []string
	for _, c := range group.List {
		if !directive.MatchString(c.Text) {
			out = append(out, strings.TrimSpace(strings.Trim(c.Text, "/*")))
		}
	}
	return address.ReplaceAllString(strings.Join(out, " "), "")
}

func sentencesOf(group *ast.CommentGroup) []int {
	var out []int
	for _, s := range stop.Split(prose(group), -1) {
		out = append(out, count(s))
	}
	return out
}

// broken is the first line that ends inside a sentence. A link, a list and a block stand on lines of their own.
func broken(group *ast.CommentGroup) string {
	for i, c := range group.List[:len(group.List)-1] {
		next := group.List[i+1].Text
		if !slices.ContainsFunc([]string{c.Text, next}, func(l string) bool { return directive.MatchString(l) || apart.MatchString(l) }) && !ended.MatchString(c.Text) {
			return c.Text
		}
	}
	return ""
}

func TestACommentIsReadAsAPersonReadsIt(t *testing.T) {
	for _, c := range []struct {
		name, comment string
		words         []int
		broken        string
	}{
		{"one sentence", "// One two three.\n", []int{3}, ""},
		{"a sentence over two lines", "// One two\n// three.\n", []int{3}, "// One two"},
		{"two sentences on a line", "// One two. etcd three.\n// Four.\n", []int{2, 2, 1}, ""},
		{"a link over two lines", "// One two\n// (https://example.com/a/b#L1-L2,\n// https://example.com/c),\n// three.\n", []int{3}, "// https://example.com/c),"},
		{"a link on a line", "// One two\n// (https://example.com/a/b#L1-L2),\n// three.\n", []int{3}, ""},
		{"a marker", "// One\n// +optional\n", []int{1}, ""},
		{"a @todo", "// One.\n// @todo: two three (todo.md).\n", []int{1}, ""},
		{"a list", "// One:\n//   - two\n//   - three\n", []int{3}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			parsed, err := parser.ParseFile(token.NewFileSet(), "a.go", c.comment+"package a\n", parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			group := parsed.Comments[0]
			if got := sentencesOf(group); !slices.Equal(got, c.words) {
				t.Errorf("sentences of %v words, want %v: %q", got, c.words, prose(group))
			}
			if got := broken(group); got != c.broken {
				t.Errorf("broken at %q, want %q", got, c.broken)
			}
		})
	}
}
