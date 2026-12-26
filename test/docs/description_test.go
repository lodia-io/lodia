// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package docs

import (
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

const (
	maxDescription = 160
	maxSearchTitle = 57
)

var head = regexp.MustCompile(`\A---\n(?:search_title: "([^"]+)"\n)?description: "([^"]+)"\n---\n`)

func TestEveryPageOfTheSiteHasATitleAndADescriptionOfItsOwn(t *testing.T) {
	site := pages(t)
	site["reference/api.md"] = read(t, "docs", "reference", "api.md")
	pageOf := map[string]string{}
	for name, page := range site {
		if name == "README.md" || name == "review-checklist.md" || strings.HasPrefix(name, "decisions/") {
			continue
		}
		found := head.FindStringSubmatch(page)
		if found == nil {
			t.Errorf("docs/%s does not open with a front matter of a description, or of a search_title and then a description, each in double quotes: the site would show its own one for the page", name)
			continue
		}
		title, description := found[1], found[2]
		if n := utf8.RuneCountInString(title); n > maxSearchTitle {
			t.Errorf("docs/%s: a search_title of %d characters, at most %d before the site's name: a search result cuts the rest", name, n, maxSearchTitle)
		}
		if i := strings.IndexAny(title, `'&/<>\`); i >= 0 {
			t.Errorf("docs/%s: a search_title with %q: the site writes that in another form, and make site would not find the title on the page", name, title[i:i+1])
		}
		if n := utf8.RuneCountInString(description); n > maxDescription {
			t.Errorf("docs/%s: a description of %d characters, at most %d: a search result cuts the rest", name, n, maxDescription)
		}
		for _, text := range []string{title, description} {
			if other, taken := pageOf[text]; taken && text != "" {
				t.Errorf("docs/%s and docs/%s have the same search_title or description", name, other)
			}
			pageOf[text] = name
		}
	}
}
