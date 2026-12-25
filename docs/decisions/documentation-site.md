# docs.lodia.io is built from `docs/`, one short page a question

Decided 2026-12-12.

## Decision

- docs.lodia.io is this repository's `docs/`, never a second copy, built by [Zensical](https://zensical.org/) and served by GitHub Pages.
- A page is for someone who runs Lodia: one task or one question, in plain words ([rule](../../.claude/rules/docs.md)).
- `test/docs` fails on a sentence of more than 30 words, and on a page of more than 700, or 2,000 in the reference.
  It holds the decisions to the same, but for the list `etcd-druid-assumptions.md`, which may have 2,000.
- The field reference, `docs/reference/api.md`, is generated from the comments in `api/v1alpha1` by [crd-ref-docs](https://github.com/elastic/crd-ref-docs), with templates in `hack/apidocs`.
- The decisions and the review checklist are for contributors: they stay on GitHub, and links to them lead there.
- `make site` builds the site, and the job `docs` runs that on every pull request: a relative link, an anchor or a picture that leads nowhere fails it.
  So does an address of the site, in any file of the repository, that names no page or heading of `docs/`.
  So does a `search_title` that no built page shows.
- Get started is run as its reader runs it: every night the page of the newest release, and on every pull request the form of the tree's page ([`test/gettingstarted`](../../test/gettingstarted)).
- `site.yml` publishes it once a release's run has succeeded, at the release's commit, or by hand.
- Links inside the repository stay relative; `hack/sitelinks` points those that leave the site at GitHub, in the copy that is built.
- A page asks no other host: the fonts are the system's, and the site carries [Mermaid](https://mermaid.js.org/).

## Why

- The text is reviewed with the code it describes, and the site shows what the newest release does.
- The first docs held 190,000 words in 42 files, more than half of them in sentences of over 40 words.
  Nine pages told how Lodia works inside, and 33 decisions had 86,787 of the words.
  Nobody reads that at night, or before a change, so both were written anew.
  The old pages are in git at [f419d9db](https://github.com/lodia-io/lodia/tree/f419d9db/docs), and the old decisions at [207e5bb4](https://github.com/lodia-io/lodia/tree/207e5bb4/docs/decisions).
- A limit that a test holds keeps the pages short when nobody remembers why they are.
- Get started is what a newcomer, or an agent, runs first, and nothing ran it: a release's check held only the version in its install line.
- Zensical comes from the authors of Material for MkDocs ([announcement](https://squidfunk.github.io/mkdocs-material/blog/2025/11/05/zensical/)) and takes `docs/` as it lies here; Hugo needs a layout of our own.

## Rejected

- **A site with a text of its own:** a second copy drifts from the first.
- **Publishing from every merge:** `main` describes what no release has yet.
- **A reference written by hand:** it repeated the comments and drifted from them.
- **A linter of prose such as [Vale](https://vale.sh/):** one more tool to install for two numbers that a short test counts.

## Consequences

- A new page needs a line in `docs/.nav.yml`.
- A field that a person has to understand is explained in its Go comment, which `kubectl explain` prints as well.
- The front page, lodia.io, is a repository of its own, [`lodia-io/lodia.io`](https://github.com/lodia-io/lodia.io): plain HTML with no build.
- Mermaid's version in the `Makefile` is moved by hand, to the major that Zensical's theme asks for.
- An address of the site is checked against the tree: one of a page added since the last release passes before the site shows it.
- The nightly run takes the release's page, which `main` cannot change: a Get started that stops working stays red until the next release.
