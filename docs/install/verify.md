---
description: "Verify the signatures and the build provenance of Lodia's Helm chart, images and lodiactl with cosign and the GitHub CLI."
---

# Verify a release

The chart and the three images of a release are signed, and each carries a record of the workflow that built it.
You need [cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3 or newer and the [GitHub CLI](https://cli.github.com/) 2.102 or newer, signed in.

The [release notes](https://github.com/lodia-io/lodia/releases) list the four references by digest.
Check each of them:

```sh
TAG=<tag of the release>
REF=ghcr.io/lodia-io/lodia@<digest>

cosign verify "$REF" \
  --certificate-identity "https://github.com/lodia-io/lodia/.github/workflows/release.yml@refs/tags/$TAG" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com

gh attestation verify "oci://$REF" -R lodia-io/lodia \
  --signer-workflow lodia-io/lodia/.github/workflows/release.yml \
  --source-ref "refs/tags/$TAG"
```

The first command proves that Lodia's release workflow signed the image, the second that it was built from that tag.

The other three are `lodia-signer`, `lodia-exec` and `charts/lodia`.
The chart names its images by digest, so what you checked is what it installs.

[`lodiactl`](../guides/access.md#a-kubeconfig-for-an-hour) has the record alone, so check the file with the second command:

```sh
gh attestation verify lodiactl -R lodia-io/lodia \
  --signer-workflow lodia-io/lodia/.github/workflows/release.yml \
  --source-ref "refs/tags/$TAG"
```

## A build of `main`

[These builds](README.md#a-build-of-main) are signed as well, by another workflow, and have no attestation.
Helm prints the digest of the newest chart:

```sh
CHART=ghcr.io/lodia-io/charts-dev/lodia
DIGEST=$(helm show chart "oci://$CHART" --devel 2>&1 | sed -n 's/^Digest: //p')
cosign verify "$CHART@$DIGEST" \
  --certificate-identity "https://github.com/lodia-io/lodia/.github/workflows/ci.yml@refs/heads/main" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The chart names its images by digest, and `cosign verify` takes the same identity for them.
