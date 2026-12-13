// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package docs

import (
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
)

func TestACommentIsShortEnoughToRead(t *testing.T) {
	read := 0
	for name, comments := range commentsOfTheCode(t) {
		for line, text := range comments {
			read++
			words := 0
			for _, s := range stop.Split(text, -1) {
				n := count(s)
				words += n
				if n > maxSentence {
					t.Errorf("%s:%d: a sentence of %d words, at most %d: %s", name, line, n, maxSentence, s)
				}
			}
			if words > maxComment {
				t.Errorf("%s:%d: a comment of %d words, at most %d: say what the code does not, at the line that it is about", name, line, words, maxComment)
			}
		}
	}
	if read == 0 {
		t.Fatal("the code has no comment")
	}
}

// commentsOfTheCode are the comments of the Go files, by file and line, but for
// tests and generated ones. Those of api/v1alpha1 are the API reference.
func commentsOfTheCode(t *testing.T) map[string]map[int]string {
	t.Helper()
	root := filepath.Join("..", "..")
	out := map[string]map[int]string{}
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
		case entry.IsDir() && (name == ".git" || name == "work" || name == "api/v1alpha1"):
			return filepath.SkipDir
		case entry.IsDir() || filepath.Ext(name) != ".go" || strings.HasSuffix(name, "_test.go"):
			return nil
		}
		fset := token.NewFileSet()
		parsed, err := parser.ParseFile(fset, file, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil || ast.IsGenerated(parsed) {
			return err
		}
		out[name] = map[int]string{}
		for _, group := range parsed.Comments {
			out[name][fset.Position(group.Pos()).Line] = prose(group)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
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

func TestACommentIsCountedAsAPersonReadsIt(t *testing.T) {
	for _, c := range []struct {
		name, comment string
		want          []int
	}{
		{"a sentence over two lines", "// One two\n// three.\n", []int{3}},
		{"a name with a small letter begins one", "// One two. etcd three.\n", []int{2, 2}},
		{"a link does not count", "// One (https://example.com/a/b#L1-L2,\n// https://example.com/c) two.\n", []int{2}},
		{"a marker does not count", "// One.\n// +optional\n", []int{1}},
		{"nor does a @todo", "// One.\n// @todo: two three (todo.md).\n", []int{1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			parsed, err := parser.ParseFile(token.NewFileSet(), "a.go", c.comment+"package a\n", parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			var got []int
			for _, s := range stop.Split(prose(parsed.Comments[0]), -1) {
				got = append(got, count(s))
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("sentences of %v words, want %v: %q", got, c.want, prose(parsed.Comments[0]))
			}
		})
	}
}
