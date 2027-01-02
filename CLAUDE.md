# CLAUDE.md

Lodia is an open-source operator for hosted Kubernetes control planes.
It runs each cluster's API server, controller manager, scheduler and etcd as pods on one management cluster, from one `ControlPlane` object, and worker nodes anywhere join with `kubeadm`.
The fact that frames everything: **controllers never call each other** — each one reads `spec`, writes its own conditions in `status`, and waits only on the conditions it cannot work without.

## Where truth lives

- `docs/` — for people who run Lodia, published at docs.lodia.io: one task or one question a page.
  A change that they would notice updates its page in the same commit, and nothing else goes there ([rule](.claude/rules/docs.md)).
- `docs/decisions/` — why it is built this way, indexed in `docs/decisions/README.md`.
  Read the relevant ones before changing an API, a controller boundary or a security property; a decision is changed in its file, never worked around in code.
  One decision is one file: a title that states it, `Decided <date>.`, then **Decision**, **Why**, **Rejected** if there was a choice, **Consequences** and **Code**, all as it stands now.
- `api/v1alpha1` — the comments of the Go types are the API reference: `kubectl explain` prints them, and `make generate` writes `docs/reference/api.md` from them.
- `test/e2e/README.md` — the gates, and what each proves.
- `docs/roadmap.md` — what is ready and what comes next.

## Working from a task

A task's body is its work order.
Read **Authority** first: what it names is decided, and work that would go against it stops.
**Out of scope** is binding.
A finding outside it goes to the task's author, who places it in the plan; one that waits on a condition goes to `todo.md`, opening with it ([decision](docs/decisions/todo-holds-what-waits.md)).
A task is not Done until **Landing** is paid: the docs above, in the same change.

## Commands

- `make generate` — deepcopy functions, the CRDs in `api/crds/` and `docs/reference/api.md` from `api/`, the CRDs' copies in `charts/lodia/files/crds/`, the copies of the admission policies of `api/policies/` in `charts/lodia/files/policies/`, and the ClusterRole of each package under `internal/controller` in `charts/lodia/files/rbac/` from its `+kubebuilder:rbac` markers; commit the result.
- `make verify` — the one check whose exit code says a change is done: generated files current, the patch that the e2e suite builds its second operator from still applying (`test/e2e/testdata/build-b.patch`), the modules tidy (`api/`, which is `go.lodia.io/lodia/api`, among them), the chart linted and rendered, the release's images built for two platforms with no push and its chart packaged with their digests and rendered, golangci-lint, kube-api-linter on `api/`, the metrics' golden and the alert rules checked by promtool, the rules' promtool tests, the dashboards linted by dashboard-linter, the metric names they and the rules read checked against what Lodia serves, unit and envtest tests, and what a restore relies on in the etcd of each minor Lodia runs, the keys its cleanup deletes and the leases (`make restore-keys`); `helm`, golangci-lint, promtool and dashboard-linter are installed on their own.
  CI runs it on every pull request in parts: `suites` runs `make test-suites` on three machines, `race` runs `make test-race restore-keys`, `docs` runs `make chart verify-release`, and `checks` runs the rest.
  `main` requires two jobs by name, and each is green only when its parts are: `test` for `suites`, and `verify` for `race` and `checks`.
  A new part goes into the `needs` of one of them.
  Two of CI's checks it leaves out, so run each when what it checks has changed: `make site` in `docs`, for a link or an anchor that leads nowhere, and `npx --yes --package renovate@44.257.9 -- renovate-config-validator --strict` in `checks`, for `.github/renovate.json5`.
- `make kube-scheduler` — builds kube-scheduler of each minor Lodia runs from the modules in `test/schedulerconfig/` into `work/kube-scheduler/`, unless a binary there already names every module at the version its module gives it; `make test-rest`, a part of `make test`, runs it first and hands the directory to the tests in `LODIA_KUBE_SCHEDULER_DIR`, and a test of the scheduler's file run without it fails with the command to run.
- `make e2e` — the suite in `test/e2e` against `E2E_KUBECONFIG`, or against a kind cluster of its own that it deletes afterwards; it refuses any other cluster (`docs/decisions/e2e-on-a-named-cluster.md`).

## Rules

- English everywhere in the repository; diagrams are mermaid inside Markdown.
- In `docs/decisions/` a claim about Kubernetes, etcd or a neighbour project carries a link to a primary source (kubernetes.io, a KEP, the project's docs or code at a commit).
  No source, no claim.
- Other projects are described, never judged: `docs/analysis.md` states what each does and cites it; our reasons live in `docs/decisions/`.
- No admission webhooks: validation is CEL in the CRD schema, and the requester's check an admission policy the API server evaluates (`docs/decisions/no-admission-webhooks.md`).
- Nothing in tests or tooling ever targets the current kube context; e2e takes a named kubeconfig or refuses to run.
- Commits follow conventional commits (`feat:`, `fix:`, `docs:`, `chore:`), each signed off with `git commit -s`, with no generated attribution trailers.
