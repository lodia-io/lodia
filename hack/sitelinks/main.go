// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command sitelinks runs in the repository's root, and copies out of docs/ what docs.lodia.io shows.
// A relative link that leaves it leads to GitHub then, at the commit, and one that leads nowhere fails the command.
// So does an address of the site that names no page or heading of docs/, in the files that the command is given.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

const repository = "https://github.com/lodia-io/lodia"

// unpublished is what docs/ holds for those who work on Lodia.
var unpublished = []string{"docs/decisions", "docs/review-checklist.md"}

var link = regexp.MustCompile(`\]\(([^)\s]+)\)`)

var address = regexp.MustCompile(`https://docs\.lodia\.io/[\w./#-]*`)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: sitelinks <commit> <copy> [file with addresses of the site]...")
		os.Exit(2)
	}
	root := os.DirFS(".")
	if err := errors.Join(run(root, os.Args[1], os.Args[2]), addresses(root, os.Args[3:])); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func addresses(root fs.FS, files []string) error {
	var problems []error
	for _, name := range files {
		text, err := fs.ReadFile(root, name)
		if err != nil {
			problems = append(problems, err)
			continue
		}
		for _, found := range address.FindAllString(string(text), -1) {
			if err := onSite(root, strings.TrimRight(found, ".")); err != nil {
				problems = append(problems, fmt.Errorf("%s links %s: %w", name, found, err))
			}
		}
	}
	return errors.Join(problems...)
}

func onSite(root fs.FS, found string) error {
	target, err := url.Parse(found)
	if err != nil {
		return err
	}
	file := path.Join("docs", target.Path)
	if info, err := fs.Stat(root, file); err == nil && info.IsDir() {
		file = path.Join(file, "README.md")
	} else {
		file += ".md"
	}
	if !published(file) {
		return fmt.Errorf("the site does not show %s", file)
	}
	if target.Fragment == "" {
		_, err = fs.Stat(root, file)
		return err
	}
	return hasHeading(root, file, target.Fragment)
}

func run(root fs.FS, commit, dst string) error {
	docs, err := fs.Sub(root, "docs")
	if err != nil {
		return err
	}
	if err := os.CopyFS(dst, docs); err != nil {
		return err
	}
	out, err := os.OpenRoot(dst)
	if err != nil {
		return err
	}
	var problems []error
	err = fs.WalkDir(docs, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || path.Ext(name) != ".md" {
			return err
		}
		page, err := fs.ReadFile(docs, name)
		if err != nil {
			return err
		}
		page, err = rewrite(root, path.Join("docs", name), commit, page)
		if err != nil {
			problems = append(problems, err)
		}
		return out.WriteFile(name, page, 0o600)
	})
	for _, file := range unpublished {
		err = errors.Join(err, out.RemoveAll(strings.TrimPrefix(file, "docs/")))
	}
	return errors.Join(append(problems, err, out.Close())...)
}

func published(file string) bool {
	return (file == "docs" || strings.HasPrefix(file, "docs/")) && !slices.ContainsFunc(unpublished, func(out string) bool {
		return file == out || strings.HasPrefix(file, out+"/")
	})
}

func rewrite(root fs.FS, name, commit string, page []byte) ([]byte, error) {
	var problems []error
	lines := bytes.SplitAfter(page, []byte("\n"))
	fenced := false
	for i, line := range lines {
		if bytes.HasPrefix(bytes.TrimLeft(line, " "), []byte("```")) {
			fenced = !fenced
		}
		if fenced {
			continue
		}
		lines[i] = link.ReplaceAllFunc(line, func(match []byte) []byte {
			target, err := url.Parse(string(match[2 : len(match)-1]))
			if err != nil || target.Scheme != "" {
				return match
			}
			file := name
			if target.Path != "" {
				file = path.Join(path.Dir(name), target.Path)
			}
			info, err := fs.Stat(root, file)
			if err == nil && target.Fragment != "" && path.Ext(file) == ".md" {
				err = hasHeading(root, file, target.Fragment)
			}
			if err != nil {
				problems = append(problems, fmt.Errorf("%s links %s: %w", name, target, err))
				return match
			}
			if target.Path == "" || published(file) {
				return match
			}
			kind := "blob"
			if info.IsDir() {
				kind = "tree"
			}
			out := fmt.Sprintf("](%s/%s/%s/%s", repository, kind, commit, file)
			if target.Fragment != "" {
				out += "#" + target.Fragment
			}
			return []byte(out + ")")
		})
	}
	return bytes.Join(lines, nil), errors.Join(problems...)
}

func hasHeading(root fs.FS, file, anchor string) error {
	page, err := fs.ReadFile(root, file)
	if err != nil {
		return err
	}
	fenced := false
	for line := range strings.Lines(string(page)) {
		if strings.HasPrefix(strings.TrimLeft(line, " "), "```") {
			fenced = !fenced
		}
		if heading := strings.TrimLeft(line, "#"); !fenced && heading != line && strings.HasPrefix(heading, " ") && slug(strings.TrimSpace(heading)) == anchor {
			return nil
		}
	}
	return fmt.Errorf("%s has no heading of the anchor #%s", file, anchor)
}

// slug is the anchor that GitHub and the site make of a heading.
func slug(heading string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == ' ':
			return '-'
		case r == '-', r == '_', unicode.IsLetter(r), unicode.IsDigit(r):
			return unicode.ToLower(r)
		}
		return -1
	}, heading)
}
