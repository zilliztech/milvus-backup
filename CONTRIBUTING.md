# Contributing to Milvus Backup

Contributions to Milvus Backup are welcome. Write all code comments, commit messages, issues, and PR descriptions in English. If you use AI coding agents in this repository, also follow [AGENTS.md](AGENTS.md).

## Workflow

We follow the standard fork-and-pull workflow against `zilliztech/milvus-backup` (`main`):

1. Fork `zilliztech/milvus-backup` on GitHub and clone your fork:
   ```shell
   git clone git@github.com:<your-username>/milvus-backup.git
   cd milvus-backup
   git remote add upstream git@github.com:zilliztech/milvus-backup.git
   ```
2. Sync with `upstream/main` and create a topic branch:
   ```shell
   git fetch upstream
   git checkout -b <branch-name> upstream/main
   ```
3. Make your changes, add or update unit tests, and push to your fork:
   ```shell
   git push origin <branch-name>
   ```
4. Open a pull request against `zilliztech/milvus-backup`.

Code owners listed in [.github/CODEOWNERS](.github/CODEOWNERS) review incoming pull requests via GitHub Pull Request reviews. Once approved and all required checks (`DCO`, `CI summary`) pass without `do-not-merge/*` labels, Mergify squash-merges the PR automatically.

## Developer Certificate of Origin (DCO)

Every commit must carry a [Developer Certificate of Origin](https://developercertificate.org/) sign-off line matching the commit author:

```text
Signed-off-by: Full Name <email@example.com>
```

Use `git commit -s` to append it automatically.

## Coding Style & Tooling

Follow [Effective Go](https://go.dev/doc/effective_go) and the [Uber Go Style Guide](https://github.com/uber-go/guide/blob/master/style.md).

Common `Makefile` targets:

| Command | Purpose |
|---------|---------|
| `make fmt` | Format Go imports and source files (`goimports`). |
| `make lint` | Run `golangci-lint` across the repository. |
| `make test` | Run Go unit tests with the race detector and coverage (`go test --race --cover ./...`). |
| `make check-configs` | Build `milvus-backup` and validate all sample YAML files under `configs/`. |
| `make gen` | Regenerate protobuf, Swagger docs, and `go:generate` outputs (`stringer`, etc.). |
| `make gen-mock` | Regenerate [`mockery`](https://github.com/vektra/mockery) mocks defined in `.mockery.yaml` after interface changes. |

## Tests & Coverage

- Bug fixes and new features should include unit tests using [`testify`](https://github.com/stretchr/testify) (`assert` / `require`).
- Codecov enforces **>= 80% patch coverage** on changed lines ([codecov.yml](codecov.yml)).

## Commits & Pull Requests

- **Titles**: Use etcd-style subjects (`scope: short imperative description in lowercase`, under 72 characters, no trailing period), for example `restore: add support for partial collection restore`. PRs are squash-merged, so the PR title becomes the commit subject on `main`.
- **Issue linking**: Every PR targeting `main` (or `v0.5`) must either reference a GitHub issue (`Fixes #1234` when fully resolved, `Related to #1234` for partial work) or include `/kind improvement` in the PR body for simple refactors, cleanups, test additions, or documentation updates. Missing both triggers `do-not-merge/missing-related-issue`.
