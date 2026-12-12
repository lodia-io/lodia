# docs.lodia.io is built from `docs/` and published with each release

Decided 2026-12-12.
Built.

## Decision

- docs.lodia.io is this repository's `docs/`, never a second copy, built by [Zensical](https://zensical.org/) and served by GitHub Pages.
- `make site` builds it, and the job `docs` runs that on every pull request: a link, an anchor or a picture that leads nowhere fails it.
- `site.yml` publishes it once a release's run has succeeded, at the release's commit, or by hand.
- Links inside the repository stay relative; `hack/sitelinks` points those that leave `docs/` at GitHub, in the copy that is built.
- A page asks no other host: the fonts are the system's, and the site carries [Mermaid](https://mermaid.js.org/).

## Why

- The text is reviewed with the code it describes, and the site shows what the newest release does.
- Zensical comes from the authors of Material for MkDocs ([announcement](https://squidfunk.github.io/mkdocs-material/blog/2025/11/05/zensical/)) and takes `docs/` as it lies here; mdBook needs a list of every page and Hugo a layout of our own.

## Rejected

- A site with a text of its own — a second copy drifts from the first.
- Publishing from every merge — `main` describes what no release has yet.

## Consequences

- A new page needs a line in `docs/.nav.yml`, a new decision none.
- The front page, lodia.io, is a repository of its own, [`lodia-io/lodia.io`](https://github.com/lodia-io/lodia.io): plain HTML with no build.
- Mermaid's version in the `Makefile` is moved by hand, to the major that Zensical's theme asks for.
