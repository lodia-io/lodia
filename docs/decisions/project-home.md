# Lodia is an Apache-2.0 project with the Go module go.lodia.io/lodia and the API group lodia.io

Decided 2026-10-23.

## Decision

- **Name:** Lodia, from Ukrainian «лодія», an old word for a boat.
- **Home:** [github.com/lodia-io/lodia](https://github.com/lodia-io/lodia), with the issues, the pull requests and CI.
- **Go modules:** `go.lodia.io/lodia` for the operator and `go.lodia.io/lodia/api` for the types and the CRDs.
- **License:** Apache 2.0.
  A contribution is signed off under the Developer Certificate of Origin, with no CLA.
- **API group:** `lodia.io`, which is also the prefix of Lodia's own labels, annotations and finalizers.
- **Field managers:** `lodia/<reconciler>`, one for each, so that an object's managed fields show who wrote what.

## Why

- None of these names can change once an object or an import somewhere has it.
- `go.lodia.io` is the project's own domain and [points at the repository](https://go.dev/ref/mod#vcs-find), so no import changes when the repository moves.
- The API is a module of its own so that a Cluster API provider or a platform imports the types without the operator's dependencies.
  Cluster API [does the same](https://github.com/kubernetes-sigs/cluster-api/blob/v1.14.3/api/go.mod).
- Lodia's neighbours are on GitHub, and so are the people who would find it or mend it.
- Apache 2.0 carries a patent grant.
  It is also the license, and the sign-off the form, that [the CNCF's charter](https://github.com/cncf/foundation/blob/f675ac22a02d9f5a600d03df5193b3400139ecce/charter.md) asks of contributions.

## Rejected

- **A repository on GitLab with a mirror on GitHub:** issues and pull requests would split between two places.
- **MIT:** it grants no patents.
- **AGPL:** it keeps clouds from reselling Lodia, but also the CNCF and part of the users out.
- **An API group under Segla's domain:** every object would carry the name of the company that began the project.
- **The repository's path as the module path:** every import would change when the repository moves.

## Consequences

- Every source file begins with a short Apache 2.0 header.
- Both modules are released together, each under [a tag of its own](releases-and-support.md).

## Code

- `go.mod` and `api/go.mod` — the modules.
- `api/v1alpha1/groupversion_info.go` — the API group.
- `hack/boilerplate.go.txt` — the header.
