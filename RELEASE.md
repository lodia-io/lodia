# Release Lodia

These steps go into the description of the release's pull request, the last one before the tag, and are ticked there, also after the merge.
Write what it changes into `body.md`, then open it with the steps below that:

```sh
sed -n '/^## /,$p' RELEASE.md >> body.md
gh pr create --title "docs: install v<version>" --body-file body.md
```

How a release is built, and what to do when a run fails, is in [CONTRIBUTING](https://github.com/lodia-io/lodia/blob/main/CONTRIBUTING.md#releasing).

## Before the tag

- [ ] Every box of [the last release's pull request](https://github.com/lodia-io/lodia/pulls?q=is%3Apr+is%3Amerged+in%3Atitle+%22docs%3A+install%22) is ticked.
- [ ] Everything meant for the release is on `main`, and [the nightlies](https://github.com/lodia-io/lodia/actions?query=event%3Aschedule) of the last night are green.
- [ ] All words that changed since the last release are read together, in `git diff v<last> origin/main`: pages, descriptions of the API, comments and messages.
  `docs/roadmap.md` and `todo.md` are read whole.
  Each pull request was reviewed alone, and one can make untrue what another says: this one mends that.
- [ ] `README.md`, `docs/getting-started.md`, `docs/install/README.md` and `docs/install/upgrade.md` name `--version <version>`.
- [ ] This pull request is merged, and nothing after it until the tag, since a nightly runs at the newest commit of `main`.
- [ ] At its merge `ci.yml` is green, `publish` too, and so is every nightly.
  This starts them all, and they take a little over an hour:

    ```sh
    for nightly in .github/workflows/nightly*.yml; do gh workflow run "${nightly##*/}" --ref main; done
    ```

## The tag

- [ ] The two signed tags are made at that merge:

    ```sh
    git fetch origin main
    git tag -s -m v<version> v<version> <commit>
    git tag -s -m api/v<version> api/v<version> <commit>
    ```

- [ ] `make release-check TAG=v<version> COMMIT=<commit>` passes: it names every rule that is not met.
- [ ] Both are pushed at once, which cannot be undone: `git push --atomic origin v<version> api/v<version>`.
- [ ] [`release.yml`](https://github.com/lodia-io/lodia/actions/workflows/release.yml) is green, and [`site.yml`](https://github.com/lodia-io/lodia/actions/workflows/site.yml) after it.
  CONTRIBUTING says [what to do when one fails](https://github.com/lodia-io/lodia/blob/main/CONTRIBUTING.md#when-a-run-fails).

## After the tag

- [ ] The notes stand above those that `release.yml` wrote: `## What is new`, what a user gains, each with its pull request, then `## Before you upgrade`, what a user has to do or will see.
  They say whether etcd-druid moved (`git diff v<last> v<version> -- charts/etcd-druid.sha256`), and if so, that [its CRDs are applied first](https://github.com/lodia-io/lodia/blob/main/docs/install/upgrade.md).
  The second command replaces the whole text, so write above what the first one saves:

    ```sh
    gh release view v<version> --json body --jq .body > notes.md
    gh release edit v<version> --notes-file notes.md
    ```

- [ ] [docs.lodia.io](https://docs.lodia.io/install/) names the version.
- [ ] Get started works with the new release: `gh workflow run nightly-getting-started.yml --ref main` is green.
  Until the release is out, that run passes without running the page.
- [ ] The front page names the version, in `index.html` of [lodia-io/lodia.io](https://github.com/lodia-io/lodia.io).
- [ ] The Cluster API provider is released, by [its own steps](https://github.com/lodia-io/cluster-api-provider-lodia/blob/main/RELEASE.md).
