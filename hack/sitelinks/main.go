// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command sitelinks copies docs/ for the build of docs.lodia.io, in the
// repository's root, and points every relative link that leaves docs/ at
// GitHub, at the commit the site is built from:
//
//	sitelinks <commit> <copy>
//
// It fails on a relative link whose file does not exist.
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
	"strings"
)

const repository = "https://github.com/lodia-io/lodia"

var link = regexp.MustCompile(`\]\(([^)\s]+)\)`)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: sitelinks <commit> <copy>")
		os.Exit(2)
	}
	if err := run(os.DirFS("."), os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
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
	return errors.Join(append(problems, err, out.Close())...)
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
			if err != nil || target.Scheme != "" || target.Path == "" {
				return match
			}
			file := path.Join(path.Dir(name), target.Path)
			info, err := fs.Stat(root, file)
			if err != nil {
				problems = append(problems, fmt.Errorf("%s links %s: %w", name, target, err))
				return match
			}
			if file == "docs" || strings.HasPrefix(file, "docs/") {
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
