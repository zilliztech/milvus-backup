# Agent Development Rules

Rules for AI coding agents (Claude Code, Codex, Cursor, ...) working in this repository.
General contributor setup and DCO sign-off live in [CONTRIBUTING.md](CONTRIBUTING.md).
Write all code comments, commit messages, issues, and PR descriptions in English.

## Worktrees

Keep the main checkout clean on `main`; never create feature branches in it. Do all branch work in a linked worktree under `.worktrees/`:

```bash
git fetch upstream
git rebase upstream/main main
git push origin main
git worktree add .worktrees/<branch-name> -b <branch-name> main
```

(If `origin` points directly to `zilliztech/milvus-backup`, sync against `origin/main` instead.)
Build, test, and commit inside `.worktrees/<branch-name>`.

## Go & Verification

- Use `//go:generate stringer -type=MyEnum` for enum types that need a `String()` method (`make gen` updates generated proto, Swagger, and `go:generate` outputs).
- Run `make gen-mock` after changing any mocked interface listed in `.mockery.yaml`.
- Before pushing, run:
  - `go fix` on the packages you touched only (not `./...`, to avoid unrelated diffs)
  - `make fmt` and `make lint`
  - `go test` on affected packages (`make check-configs` when touching `configs/` or config loading)

## Testing

Use [`testify`](https://github.com/stretchr/testify) assertions rather than hand-written `if` checks with `t.Errorf` / `t.Fatalf`:

- `assert` reports a failure and continues — use it for the assertions under test so one run reports every mismatch.
- `require` aborts immediately — use it for setup and preconditions where continuing would panic or produce noise.

```go
require.NoError(t, Write(ctx, cli, backupDir, info))
got, err := Read(ctx, cli, backupDir)
require.NoError(t, err)
assert.Len(t, got.GetCollectionBackups(), 1)
```

Use PascalCase for subtest names in `t.Run()`, e.g. `t.Run("SecretValueIsMasked", ...)`.
See `internal/cfg/param/value_test.go` for the intended table-driven style.

## Commit & PR Titles

Use etcd-style subjects — `scope: short imperative description in lowercase`:

```text
backup: scope index extra etcd scan to backed-up collections
restore: add support for partial collection restore
storage: replace per-file copy verification with batched prefix verify
ci: skip workflow runs for non-code path changes
```

- **scope** names the component touched (`backup`, `restore`, `storage`, `milvus`, `task`, `migrate`, `cfg`, `client`, `cmd`, `ci`, `docs`, `test`, ...).
- Start the description lowercase in imperative mood ("add", not "added"), with no trailing period, under 72 characters.
- Avoid Conventional Commits (`feat:`, `fix(storage):`).
- **PRs are squash-merged, so the PR title is what lands in git history** (with ` (#NNNN)` appended). Apply this format to the PR title above all, leave room for the suffix, and sign commits with DCO (`git commit -s`).

## Pull Requests

Target `zilliztech/milvus-backup` (`main`, or `v0.5` for backports). Every PR targeting `main` or `v0.5` must either link an issue or carry `/kind improvement`, or Mergify adds `do-not-merge/missing-related-issue` and blocks merging:

- **Simple improvement** (refactor, cleanup, test-only change, doc update, chore): include `/kind improvement` in the PR body and skip filing an issue.
- **Bug fix or feature**: open an issue describing the problem first, then link it in the PR body:
  - `Fixes #1234` only when the PR fully resolves the issue (auto-closes on merge).
  - `Related to #1234` / `Part of #1234` for partial work so the issue stays open.

PR body format (a test plan section is optional):

```markdown
<Fixes #1234 | Related to #1234 | /kind improvement>

## Summary
<brief description of why and what changed>

## Changes
- <change 1>
- <change 2>
```

## Issue Replies

When replying to an issue to ask for information only the reporter can supply (logs, `backup.yaml`, Milvus and milvus-backup versions, or steps to reproduce), apply the `triage/needs-information` label in the same pass. Never apply it when the issue is waiting on maintainer work — it starts the automated stale/close countdown documented in [docs/issue_lifecycle.md](docs/issue_lifecycle.md).
