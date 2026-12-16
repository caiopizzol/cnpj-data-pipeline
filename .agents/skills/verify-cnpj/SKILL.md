---
name: verify-cnpj
description: Verify CNPJ pipeline changes through the installed CLI, PostgreSQL and Parquet. Use before handing off changes to ingestion, recovery, output schemas, recipes or checks.
---

# Verify the CNPJ pipeline

Run from the repository root. Find the user journey in [FEATURE_MAP.md](../../../FEATURE_MAP.md).
Use the local fixtures below for repeatable checks. Live Receita downloads need separate evidence.

## Start

Run `uv sync --frozen`, then `uv run --frozen cnpj-pipeline --help`. Expect month, force and ECF options.
Check `docker info` before database or image checks. Use `uvx --from rust-just just` if Just is missing.
Run one verification at a time in each checkout. Reports use fixed names.

## Drive

- Run `just verify-changed` for the current diff, including staged, unstaged and untracked paths.
  Pass a branch as in `just verify-changed HEAD~1` to change the default base of `origin/main`.
  Read `.verification/changed.json` for the paths, chosen recipes, fresh reports and exit code.
- Run `just check-fast` for guards, types, formatting and unit tests without PostgreSQL.
- Run `just verify-recovery` for the installed wheel, interrupted loads, retries and ECF refresh.
  A failed shard leaves no completed company file or manifest. Retry matches a clean export.
  The next run downloads nothing. PostgreSQL retains completed archives across interruptions.
- Run `just verify-parity` for all fixture tables. Check column order, types and duplicate counts
  across PostgreSQL and both Parquet layouts. Database audit timestamps are excluded.
- Run `just verify-properties` for generated values, import boundaries and database restart sequences.
  Keep any minimized failing input from Hypothesis as a regression case.
- Run `just verify-mutations` to check that tests detect changes to CNPJ check digits.
- Run `just verify` before delivery. This runs mutations and the full suite with isolated PostgreSQL.
  The Linux image test is separate. Run `just verify-image` on Linux to build and exercise it.
  CI checks both AMD64 and ARM64.

## Evidence and cleanup

Record the command, revision, exit status, test counts, failures and skips. Quote the failing case.
Inspect the matching JUnit file under `.verification/` after each run. The report names are
`fast.xml`, `recovery.xml`, `parity.xml`, `properties.xml`, `check.xml` and `image.xml`.
Each row in `mutations.tsv` must say `killed`. An empty report fails verification.
A failed command can stop before writing a report. Check freshness before citing earlier results.
Reproduce a failing integration test with `sh scripts/with-postgres.sh uv run --frozen pytest -x NODEID`,
substituting its pytest node ID. Rerun the original command after fixing it.
The wrappers remove their own containers and image tag. Keep the reports. Never reset a shared database.
