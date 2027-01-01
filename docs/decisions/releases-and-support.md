# A release is cut by two signed tags, and anyone can verify all of it

Decided 2026-10-25.

## Decision

- **What ships:** four images and the chart, all in `ghcr.io/lodia-io`.
  `ko` builds the images for amd64 and arm64 on distroless, each with [an SBOM](https://ko.build/features/sboms/), and the chart names them by digest.
- **`lodia-signer`, `lodia-exec` and `lodia-etcd` change only with what they are built from:** `.ko.yaml` keeps out the commit that Go [writes](https://pkg.go.dev/cmd/go@go1.27.5#hdr-Compile_packages_and_dependencies) into programs.
- **Two tags at one commit** cut it, `v<version>` and `api/v<version>`, both signed by the maintainer.
  The second is [how Go finds](https://go.dev/ref/mod#vcs-version) the version of a module in a subdirectory.
  A ruleset keeps both from being moved or deleted.
- **The tag is checked before it is pushed**, with `make release-check`, and again by the workflow.
  Its commit has to be on `main`, with CI and every nightly green at it.
- **The steps are a list with boxes**, [`RELEASE.md`](../../RELEASE.md), copied into the description of the release's pull request and ticked there.
- **The GitHub release comes last.**
  The workflow pushes all five, pulls them with no credentials, signs them, attests where they came from, and [verifies all that](../install/verify.md) as a user does.
- **The signature needs no key:** it names the workflow and the tag, through GitHub's OIDC.
- **Each commit of `main` is published, too**, once all of `ci.yml` is green at it: the same images and chart, signed.
  Its version is `0.0.0-<time>-<commit>`, [Go's form](https://go.dev/ref/mod#pseudo-versions) for a commit with no release before it, and its chart goes to `charts-dev`.
  It is [for trying things out](../install/README.md#a-build-of-main), and nothing deletes it.
- **Lodia's CRDs are templates of the chart**, and they stay when the chart is uninstalled.
- **Renovate** opens its pull requests once a week, most small updates in one, and a fix for a security alert at any time.
- **Support:** until 1.0 only the newest release gets fixes, from 1.0 on the two newest minors.

## Why

- With the commit in them, every release would restart each API server, scheduler and node proxy.
- A signature without a key leaves none to guard or replace.
- A user checks the tag in a signature, so a tag has to mean one commit for good, and its faults to be found before the push.
- With the release last, none exists that somebody cannot pull or verify.
- Helm [never upgrades](https://github.com/helm/helm-www/blob/d869ccd3db838b63cee08bffb8400e1a9221c3ee/docs/topics/charts.mdx?plain=1#L1052-L1056) what is in a chart's `crds/`.
  With old CRDs the API server refuses an apply that carries a new field, the operator's own too, and [drops](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#field-pruning) it from other writes.
  As templates they come with the operator that needs them.
- Without builds of `main` a fix helps nobody until the next release.
  [Envoy Gateway](https://github.com/envoyproxy/gateway/blob/01556dfc50dae02bbfc224de407888a043f314e7/.github/workflows/build_and_test.yaml) waits for its tests before it publishes `main`, and [Cilium](https://github.com/cilium/cilium/blob/c654121f77d16598b823da51910ba7219ab9a1de/.github/workflows/push-chart-ci.yaml) has another address for such charts.

## Rejected

- **An issue for each release**, as [Kueue](https://github.com/kubernetes-sigs/kueue/blob/48134195f871750f3274c47794605e682c3b5000/.github/ISSUE_TEMPLATE/NEW_RELEASE.md) has: a release here is one pull request and two tags.
- **One version for the newest build**, as Envoy Gateway's `0.0.0-latest`: it does not say what a cluster runs, and a slow run can move it back.
  The versions sort by time, so Helm's `--devel` finds the newest.
- **The releases' address for those charts:** Artifact Hub would list every merge as a version.
- **Dockerfiles and buildx:** slower, and the SBOM is extra work.
- **Chainguard's static image:** without a subscription there is [only `latest`](https://edu.chainguard.dev/chainguard/chainguard-images/about/images-categories/), which cannot be pinned to a release.
- **A chart of its own for the CRDs:** one more step for everybody, where `crds.enabled` serves those who manage CRDs themselves.
- **etcd-druid's CRDs applied by the chart:** Helm [refuses](https://github.com/helm/helm/blob/v4.3.1/pkg/action/validate.go#L94-L97) them as templates, since an install applies the dependency's `crds/` first.
  A Job before the upgrade, [off by default](https://github.com/prometheus-community/helm-charts/blob/79b0dfcf08a99fc24e748ec7c7dc08af1c387aaf/charts/kube-prometheus-stack/values.yaml#L39-L40) in kube-prometheus-stack, needs an image that may change CRDs.

## Consequences

- A breaking change is a pull request whose title has a `!`.
  Without one the next release takes over the tenants of the last, which [a nightly test](../../test/e2e/README.md#what-each-run-proves) holds.
- etcd-druid's chart, image and Go module move in one pull request.
  [People apply its CRDs](../install/upgrade.md) before the upgrade, and the release notes say when.
- Not built: OpenSSF's Scorecard, published from CI.

## Code

- `.github/workflows/release.yml` — the release, whose order `TestTheReleaseWorkflowRunsItsStepsInOrder` holds.
- The job `publish` of `.github/workflows/ci.yml` — the builds of `main`, held by `hack/releasecheck/mainbuild_test.go`.
- `hack/releasecheck` — the check of a tag.
- `.ko.yaml`, the `release-*` targets of the `Makefile`, `.github/renovate.json5`.
