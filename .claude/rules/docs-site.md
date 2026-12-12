---
paths:
  - "docs/**"
  - "mkdocs.yml"
  - "hack/site/**"
  - "hack/sitelinks/**"
---

# The documentation site

- docs.lodia.io is built from `docs/` ([decision](../../docs/decisions/documentation-site.md)): run `make site` after a change to a page, a heading or a link.
- A new page gets a line in `docs/.nav.yml`; a new decision none.
- Links inside the repository are relative, as GitHub reads them.
