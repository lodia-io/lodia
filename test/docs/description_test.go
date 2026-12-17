// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package docs

import (
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

const maxDescription = 160

var description = regexp.MustCompile(`\A---\ndescription: "([^"]+)"\n---\n`)

func TestEveryPageOfTheSiteHasADescriptionOfItsOwn(t *testing.T) {
	site := pages(t)
	site["reference/api.md"] = read(t, "docs", "reference", "api.md")
	pageOf := map[string]string{}
	for name, page := range site {
		if name == "README.md" || name == "review-checklist.md" || strings.HasPrefix(name, "decisions/") {
			continue
		}
		found := description.FindStringSubmatch(page)
		if found == nil {
			t.Errorf("docs/%s does not open with a description in its front matter: the site would show its own one for the page", name)
			continue
		}
		if n := utf8.RuneCountInString(found[1]); n > maxDescription {
			t.Errorf("docs/%s: a description of %d characters, at most %d: a search result cuts the rest", name, n, maxDescription)
		}
		if other, taken := pageOf[found[1]]; taken {
			t.Errorf("docs/%s and docs/%s have the same description", name, other)
		}
		pageOf[found[1]] = name
	}
}
