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

func TestAnItemWithNoBlankLineAboveContinuesAList(t *testing.T) {
	for name, page := range pages(t) {
		for _, line := range intoTheBlockAbove(page) {
			t.Errorf("docs/%s: %q needs a blank line before it: without one the site runs it into the paragraph or block above", name, line)
		}
	}
}

// intoTheBlockAbove are the list items that the site's Markdown reads as more
// of the paragraph or block above, where GitHub does not: an item with no
// blank line above it continues a list that an item at its indent or a lower
// one began since the last blank line or heading, or follows a heading that
// it reaches. The check counts a # line as a heading only at its block's
// column: 0, or the indent of a block that starts four spaces in or more after
// a blank line.
func intoTheBlockAbove(page string) []string {
	var out []string
	start, column, floor, blank, fresh, fenced := -1, 0, 0, true, true, false
	for line := range strings.Lines(page) {
		text := strings.TrimLeft(strings.TrimRight(line, "\n"), " ")
		indent := len(strings.TrimRight(line, "\n")) - len(text)
		fence := strings.HasPrefix(text, "```")
		if blank && text != "" {
			column = 0
			if indent >= 4 {
				column = indent
			}
			blank = false
		}
		switch {
		case fenced:
			fenced = !fence
			continue
		case text == "":
			blank, fresh, floor = true, true, 0
			continue
		case strings.HasPrefix(text, "#") && indent == column:
			fresh, floor = true, column
			continue
		case item.MatchString(text):
			if fresh && indent >= floor {
				start = indent
			} else if fresh || start < 0 || start > indent {
				out = append(out, text)
			}
		case fresh:
			start = -1
		}
		fresh, fenced = false, fence
	}
	return out
}

func TestWhatRunsIntoTheBlockAboveIsFound(t *testing.T) {
	for _, c := range []struct {
		name, page string
		want       []string
	}{
		{"an item after a paragraph of the item above", "1. One.\n\n    More.\n2. Two.\n", []string{"2. Two."}},
		{"an item after a block of code of the item above", "1. One.\n\n    ```sh\n    a\n    ```\n2. Two.\n", []string{"2. Two."}},
		{"an item after a nested list", "- One:\n\n    - a;\n    - b.\n- Two.\n", []string{"- Two."}},
		{"a nested item after a paragraph of the nested item above", "- One:\n\n    - a:\n\n        More.\n    - b.\n\n- Two.\n", []string{"- b."}},
		{"a nested list after a paragraph of its item", "- One.\n\n    More:\n    - a;\n    - b.\n\n- Two.\n", []string{"- a;", "- b."}},
		{"a list after a paragraph", "Text:\n- a\n- b\n", []string{"- a", "- b"}},
		{"an item after a blank line", "1. One.\n\n    More.\n\n2. Two.\n", nil},
		{"an item after a sentence on the next line", "- One.\n  More.\n- Two.\n", nil},
		{"a nested list that starts on the next line", "- One:\n    - a;\n    - b.\n- Two.\n", nil},
		{"a list after a heading", "## Steps\n- a\n- b\n", nil},
		{"an item after a blank line after a heading inside the item above", "- One:\n\n    ## H\n\n- Two.\n", nil},
		{"a list after a paragraph after a heading", "## Steps\nText:\n- a\n", []string{"- a"}},
		{"a list after an indented heading inside a paragraph", "Text\n    # x\n- a\n", []string{"- a"}},
		{"an item after a heading inside the item above", "1. Run:\n\n    Text\n    # x\n2. Two.\n", []string{"2. Two."}},
		{"an item after a line in the item above that starts with #", "- One:\n    # x\n- Two.\n", nil},
		{"an item after a heading at the column of the item above", "1. Run:\n\n    Text\n# x\n2. Two.\n", []string{"2. Two."}},
		{"a list after a line of a paragraph that starts with #", "Text\n  # x\n  - alpha\n", []string{"- alpha"}},
		{"a list after a heading after a paragraph of the item above", "1. One.\n\n    More.\n\n## Next\n- a\n", nil},
		{"a list after a heading after a paragraph", "Text\n## Steps\n- a\n", nil},
		{"a list after a heading that ends a list", "- alpha\n## H\nText\n- beta\n", []string{"- beta"}},
		{"a block of code that holds a list", "```yaml\n- a:\n\n    b: c\n- d\n```\n", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := intoTheBlockAbove(c.page); !slices.Equal(got, c.want) {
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
