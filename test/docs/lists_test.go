// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package docs

import (
	"regexp"
	"slices"
	"strings"
	"testing"
)

var item = regexp.MustCompile(`^(- |\d+\. )`)

func TestWhatBelongsToAListItemIsIndentedByFourSpaces(t *testing.T) {
	for name, page := range pages(t) {
		for _, line := range outsideTheirItem(page) {
			t.Errorf("docs/%s: %q needs four spaces before it: with fewer the site ends the list there, and counts its steps from 1 again", name, line)
		}
	}
}

// outsideTheirItem are the blocks and the nested items that the site's
// Markdown takes out of the list item above them, where GitHub does not.
func outsideTheirItem(page string) []string {
	var out []string
	listed, blank, fenced := false, false, false
	for line := range strings.Lines(page) {
		text := strings.TrimLeft(strings.TrimRight(line, "\n"), " ")
		indent := len(strings.TrimRight(line, "\n")) - len(text)
		fence := strings.HasPrefix(text, "```")
		switch {
		case fenced:
			fenced = !fence
			continue
		case text == "":
			blank = true
			continue
		case indent == 0:
			listed = item.MatchString(text)
		case listed && indent < 4 && (blank || fence || item.MatchString(text)):
			out = append(out, text)
		}
		blank, fenced = false, fence
	}
	return out
}

func TestAnItemAfterABlockOfTheItemAboveFollowsABlankLine(t *testing.T) {
	for name, page := range pages(t) {
		for _, line := range intoTheItemAbove(page) {
			t.Errorf("docs/%s: %q needs a blank line before it: without one the site runs it into the item above", name, line)
		}
	}
}

// intoTheItemAbove are the list items that follow a block of the item above,
// a paragraph, a block of code or a nested list after a blank line, with no
// blank line between: the site's Markdown reads them as more of that block.
func intoTheItemAbove(page string) []string {
	var out []string
	inner, blank, fenced := false, false, false
	for line := range strings.Lines(page) {
		text := strings.TrimLeft(strings.TrimRight(line, "\n"), " ")
		indent := len(strings.TrimRight(line, "\n")) - len(text)
		fence := strings.HasPrefix(text, "```")
		switch {
		case fenced:
			fenced = !fence
			continue
		case text == "":
			blank, inner = true, false
			continue
		case indent >= 4 && blank:
			inner = true
		case indent == 0 && item.MatchString(text):
			if inner {
				out = append(out, text)
			}
			inner = false
		}
		blank, fenced = false, fence
	}
	return out
}

func TestWhatRunsIntoTheItemAboveIsFound(t *testing.T) {
	for _, c := range []struct {
		name, page string
		want       []string
	}{
		{"after a paragraph", "1. One.\n\n    More.\n2. Two.\n", []string{"2. Two."}},
		{"after a block of code", "1. One.\n\n    ```sh\n    a\n    ```\n2. Two.\n", []string{"2. Two."}},
		{"after a nested list", "- One:\n\n    - a;\n    - b.\n- Two.\n", []string{"- Two."}},
		{"after a blank line", "1. One.\n\n    More.\n\n2. Two.\n", nil},
		{"after a sentence on the next line", "- One.\n  More.\n- Two.\n", nil},
		{"after a nested list that starts on the next line", "- One:\n    - a;\n    - b.\n- Two.\n", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := intoTheItemAbove(c.page); !slices.Equal(got, c.want) {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}

func TestWhatLeavesAListItemIsFound(t *testing.T) {
	for _, c := range []struct {
		name, page string
		want       []string
	}{
		{"a block at four", "1. One.\n\n    ```sh\n    a\n    ```\n\n2. Two.\n", nil},
		{"a block at three", "1. One.\n\n   ```sh\n   a\n   ```\n\n2. Two.\n", []string{"```sh"}},
		{"a paragraph at two", "- One.\n\n  More.\n", []string{"More."}},
		{"a sentence on the next line", "- One.\n  More.\n", nil},
		{"a nested item at two", "- One:\n  - two\n", []string{"- two"}},
		{"a block of code that holds a list", "```yaml\n- a\n\n  b: c\n```\n", nil},
		{"an indented block after the list", "- One.\n\nText.\n\n  More.\n", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := outsideTheirItem(c.page); !slices.Equal(got, c.want) {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}
