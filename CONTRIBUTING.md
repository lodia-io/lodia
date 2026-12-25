# Contributing to Lodia

Lodia is designed in the open.
[docs.lodia.io](https://docs.lodia.io/), built from [`docs/`](docs/README.md), says how to run it, and [`docs/decisions/`](docs/decisions/README.md) why it is built this way.
A pull request that changes behaviour updates both in the same commit, and one that goes against a decision changes the decision's file first.
Every pull request is reviewed against the [review checklist](docs/review-checklist.md).
Taking part means following the [code of conduct](CODE_OF_CONDUCT.md).

## Build and test

You need Go (the version in `go.mod`), Docker for the end-to-end suite, [golangci-lint](https://golangci-lint.run/), [Helm](https://helm.sh/), promtool from [Prometheus](https://github.com/prometheus/prometheus/releases) and [dashboard-linter](https://github.com/grafana/dashboard-linter/releases), the last four at the versions in [`ci.yml`](.github/workflows/ci.yml).
Every other tool runs through `go tool`, except ko, hydrophone, yq, crane, kube-api-linter and crd-ref-docs, which run through `go run` at a version of their own (`Makefile`).
`make getting-started` runs the `kind`, `helm`, `kubectl` and `openssl` of your `PATH`, as the reader of [Get started](docs/getting-started.md) does.
It runs the page of the newest release, and with `GETTING_STARTED_PAGE=tree` the one you have changed.

| command | does |
|---|---|
| `make generate` | deepcopy functions, CRDs and `docs/reference/api.md` from `api/`, the chart's copies of the CRDs and of the admission policies in `api/policies/`, and the ClusterRole of each package under `internal/controller` from its RBAC markers; commit the result |
| `make verify` | the check that says a change is done: generated files current, the patch that the e2e suite builds its second operator from still applying (`test/e2e/testdata/build-b.patch`), the modules tidy, the chart linted and rendered, the release's images built for two platforms with no push, `lodia-signer` and `lodia-exec` with the same digest under another version and where git finds no commit, and its chart packaged with their digests and rendered, lint, kube-api-linter on `api/`, the metrics' golden and the alert rules checked by promtool, the rules' promtool tests, the dashboards linted by dashboard-linter, the metric names they and the rules read checked against what Lodia serves, unit and envtest tests, and the etcd keys a restore's cleanup deletes against each minor Lodia runs (`make restore-keys`); it does not validate `.github/renovate.json5`, which CI's `verify` job does with `npx --yes --package renovate@44.257.9 -- renovate-config-validator --strict`, so run that when the file changes |
| `make e2e` | the end-to-end suite on a kind cluster of its own ([`test/e2e/README.md`](test/e2e/README.md)) |
| `make conformance` | the Kubernetes conformance suite against a tenant with two nodes, on a kind cluster of its own ([`test/e2e/README.md`](test/e2e/README.md#run-one-yourself)) |

The tests of Lodia's calls to etcd run etcd's release binary at `versions.EtcdVersion`, the etcd that etcd-wrapper runs in production, and no embedded etcd, and restore a member with the release's `etcdutl` beside it.
`make test` and `make fleet` fetch both into `work/etcd` first (`make etcd`); a test run by hand needs `LODIA_ETCD_BINARY="$(go run ./test/etcdbinary work/etcd)"`.
A test binary that `go test`'s timeout or a SIGKILL ended skips its cleanup: on Linux the kernel ends its etcd with it.
On macOS the etcd stays on its port and its `etcd-*` directory stays in `$TMPDIR`: `ps -eo pid,ppid,command | grep -- '--data-dir.*/etcd-'` lists them, a leftover's parent is process 1 and its directory is `lsof -a -p <pid> -d cwd`, `kill` it and remove the directory.

The tests of the scheduler's configuration file run kube-scheduler of each minor Lodia runs, built from source by the repository's Go toolchain from the modules in `test/schedulerconfig`.
`make test` builds them into `work/kube-scheduler` first (`make kube-scheduler`), and builds one again only when it names a module at another version than its module's `go.mod` gives it; a test run by hand needs `LODIA_KUBE_SCHEDULER_DIR="$(go run ./test/schedulerbinary work/kube-scheduler)"`.

CI runs `make verify` (its `make test-suites` in the job `test`, its `make chart verify-release` in `docs`), `make site`, `make e2e`, `make e2e-ha`, `make e2e-restore` (in two jobs), `make e2e-gateway`, `make e2e-loadbalancer`, `make e2e-upgrade` and `make e2e-maintenance` on every pull request, and every night `make conformance`, `make e2e-gateway-g6`, `make conformance-gateway`, `make fleet`, `make e2e-hold`, `make e2e-upgrade-ha`, `make e2e-last-release`, `make e2e-rotation`, `make getting-started`, and `make e2e-ha`, `make e2e-restore`, `make e2e-upgrade` and `make e2e-maintenance` with their nightly tests.

`test/rules/lodia_test.yaml`, promtool's cases of the alert rules, is generated and never edited by hand.
To add or change a case, edit the alert's function in `test/rules/cases_test.go`, run `go test ./test/rules/ -update` and commit the file it rewrites.
`go test ./test/rules/` fails when the committed file differs from what the cases generate.

A test is for a fault that no other test notices: make the fault, see the test red, and take the fault back ([decision](docs/decisions/a-test-is-for-a-fault.md)).

To run a commit that is not on `main`, where [each is published](docs/install/README.md#a-build-of-main), build its images and install the chart from the tree:

```sh
VERSION="$(git describe --tags --match 'v[0-9]*' --always --dirty)" KO_DOCKER_REPO=<registry> go run github.com/google/ko@v0.19.1 build \
  --base-import-paths --platform=linux/amd64,linux/arm64 ./cmd/lodia ./cmd/lodia-signer ./cmd/lodia-exec
helm dependency build charts/lodia
helm install lodia charts/lodia -n lodia-system --create-namespace \
  --set image.repository=<registry>/lodia,image.digest=sha256:… \
  --set signerImage.repository=<registry>/lodia-signer,signerImage.digest=sha256:… \
  --set execImage.repository=<registry>/lodia-exec,execImage.digest=sha256:…
```

## Docs

- A page is for someone who runs Lodia: one task or one question, in plain words and short sentences.
  `go test ./test/docs` fails on a sentence of more than 30 words and on a page of more than 700, the decisions included.
  `docs/reference/`, `test/e2e/README.md` and `docs/decisions/etcd-druid-assumptions.md`, to look things up in, may have 2,000.
- Each fact once, in its home, and a link to it elsewhere.
  A field's home is its comment in `api/v1alpha1`, and a reason's is [`docs/decisions/`](docs/decisions/README.md).
  The README shows the `ControlPlane` of Get started, and `test/gettingstarted` holds the two equal.
- A decision says what was decided, why, what was rejected and what follows, as it stands now, and every claim in it about Kubernetes or a neighbour carries a source.
- Markdown uses one sentence per line.
- A comment in the code says what the code cannot, at the line that it is about ([decision](docs/decisions/comments-say-what-code-cannot.md)).
  The same test fails on a sentence of more than 30 words there, on a comment of more than 80, and on a line that breaks inside a sentence.
- `make site` builds docs.lodia.io into `work/docs/site` and fails on a link that leads nowhere.

## Commits

- [Conventional commits](https://www.conventionalcommits.org/): `feat:`, `fix:`, `docs:`, `chore:`.
- Every commit is signed off: its `Signed-off-by` line certifies the [Developer Certificate of Origin](https://developercertificate.org/).
  `git commit -s` adds the line; the DCO check on a pull request refuses a commit without one.

## Builds of `main`

The job `publish` of [`ci.yml`](.github/workflows/ci.yml) publishes each commit of `main` at which all other jobs passed ([how to install one](docs/install/README.md#a-build-of-main)).
When that job fails for a cause outside the commit, re-run it: a release needs the whole run green.

## Releasing

A release is two signed annotated tags at one commit, `v<version>` and `api/v<version>`, which the maintainer cuts; `release.yml` runs on `v<version>` and publishes the images and the chart ([releases-and-support](docs/decisions/releases-and-support.md)).
`make release-check` reads GitHub with `GITHUB_TOKEN`, else with the signed-in GitHub CLI's.

1. Merge the pull request that names `--version <version>` in the install commands of `README.md`, `docs/getting-started.md` and `docs/install/README.md` and in the upgrade command of `docs/install/upgrade.md`.
   It is the last merge before the tag: every nightly must have passed at the commit that gets the tag, and a later merge moves `main` past it.
   Until the release is out, `main`'s docs name a version that does not exist yet, and `nightly-getting-started` passes without running the page.
2. Run `make release-check TAG=v<version> COMMIT=<commit>`, `<commit>` being that merge.
   It names every rule that is not met, each missing nightly among them with the command that dispatches it, `gh workflow run <file> --ref main`.
   Dispatch them and wait for them, about two hours.
   Once `main` has moved past the commit, a dispatch runs at the new head: re-run a red nightly of the commit with `gh run rerun <id>` instead.
3. Tag the commit: `git tag -s -m v<version> v<version> <commit>` and `git tag -s -m api/v<version> api/v<version> <commit>`.
4. Run `make release-check TAG=v<version> COMMIT=<commit>` until it passes, then `git push --atomic origin v<version> api/v<version>`.
   `site.yml` publishes docs.lodia.io once `release.yml` has succeeded.
5. Write the notes above those that `release.yml` made: `## What is new`, what a user gains, each with its pull request, then `## Before you upgrade`, what a user has to do or will see.
   `gh release edit v<version> --notes-file <file>` replaces the whole text, so start from what `gh release view v<version> --json body --jq .body` prints: the chart's reference and the digests.
6. Move the version on the front page, in [`lodia-io/lodia.io`](https://github.com/lodia-io/lodia.io).

The four packages `lodia`, `lodia-signer`, `lodia-exec` and `charts/lodia` take the repository's visibility, public, when a run's push creates them ([GitHub's docs](https://github.com/github/docs/blob/d7487f5debb5a5a2a6e65e6f9fa539266f5f8db6/content/packages/managing-github-packages-using-github-actions-workflows/publishing-and-installing-a-package-with-github-actions.md?plain=1#L60-L62)).
A run that finds any of them private stops at the anonymous pull: make it public in its package settings (Danger Zone, Change visibility), then re-run the job on the same tag.
The chart is reproducible, so the re-run pushes the chart digest the first run pushed.

A run that fails:

- The tag check refused it on what GitHub says, a `ci.yml` run or a nightly that is not green: re-run the job once that is green, since the run pushed nothing.
  A refusal on the commit's content never reaches the workflow, because `make release-check` refuses it before the push.
- A cause outside the commit, such as a registry or Sigstore that was away: re-run the job.
  It pushes the same digests again.
- Any other failure: fix it on `main` and cut the next pre-release the same way, `v0.1.0-alpha.2` after `v0.1.0-alpha.1`.
  The failed tags stay, because the tag ruleset `release-tags` blocks moving and deleting them.
  Delete the failed run's versions of `charts/lodia` and `lodia` by hand, with a classic token that has `read:packages` and `delete:packages` ([the endpoint](https://github.com/github/rest-api-description/blob/c9c95fe34ced05fe076001f5c55704742bc8e7f8/descriptions/api.github.com/api.github.com.2022-11-28.yaml#L41855-L41859)), so that no unsigned, unreleased chart stays installable.
  Leave those of `lodia-signer` and `lodia-exec`: another release or a build of `main` may run the same digest.
  Never delete a package whole: it holds the other releases and the builds of `main`.
