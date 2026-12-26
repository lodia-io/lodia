---
paths:
  - "docs/**"
  - "context7.json"
  - "mkdocs.yml"
  - "hack/apidocs/**"
  - "hack/site/**"
  - "hack/sitelinks/**"
  - "test/docs/**"
  - "test/e2e/README.md"
  - "RELEASE.md"
---

# The documentation

- A page is for someone who runs Lodia, perhaps at night with an alert: one task or one question, what to type first, and how to see that it worked.
- It leaves out how Lodia does it inside, which controller writes what, measurements, lists of tests and reasons: the code, the tests, commit messages and `docs/decisions/` hold those.
- Plain words and short sentences: `test/docs` fails on a sentence of more than 30 words and on a page of more than 700, in a decision too.
  A page to look things up in may have 2,000: `docs/reference/`, `test/e2e/README.md` and `docs/decisions/etcd-druid-assumptions.md`.
- A decision is for someone about to change what it decides: what was decided, why, what was rejected and what follows, as it stands now.
  What a comment, a test or a rule says already stays out of it, and a decision that somebody would look up by itself gets a file and a line in `docs/decisions/README.md`.
- A change replaces text: when a page grows, something in it goes.
- `docs/reference/api.md` is written by `make generate` from the comments in `api/v1alpha1`: change the comment, never the page.
- docs.lodia.io shows `docs/` but for `docs/decisions/` and `docs/review-checklist.md` ([decision](../../docs/decisions/documentation-site.md)).
  A new page gets a line in `docs/.nav.yml`, and a `description` in its front matter: what search engines and agents show of it, in the words that somebody would search for.
  Where the page's name in `docs/.nav.yml` does not hold those words, a `search_title` before the `description` gives the page's `<title>` and link card; the heading and the navigation stay.
- A block or a list inside a list item is indented by four spaces: with fewer the site ends the list there, which GitHub does not show.
  A list item with no blank line above it continues a list that an item at its indent or a lower one began since the last blank line or heading, or follows a heading that it reaches: else the site runs it into the paragraph or block above.
- Links inside the repository are relative, as GitHub reads them; run `make site` after a change to a page, a heading or a link.
  Those of `RELEASE.md` are absolute: it goes into the description of a pull request, where a relative one leads nowhere.
- `context7.json` says which pages [Context7](https://context7.com/docs/library-owners) gives to coding agents, and the rules that they get with them.
  A rule there repeats what a page says, so change both.
- `docs/getting-started.md` is run every night as it is written, at the newest release: its commands are `sh` blocks and its manifests `yaml` blocks that start a line, which `test/gettingstarted` holds.
  After a change to it, run `make getting-started GETTING_STARTED_PAGE=tree`.
