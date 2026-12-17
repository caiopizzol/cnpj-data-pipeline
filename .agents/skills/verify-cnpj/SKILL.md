---
name: verify-cnpj
description: Verify CNPJ pipeline changes through the installed CLI, PostgreSQL and Parquet. Use before handing off changes to ingestion, recovery, output schemas, recipes or checks.
---

# Verify the CNPJ pipeline

Run `uv sync --frozen` and `just verify-changed` from the repository root. Use `uvx --from rust-just just` if Just is missing. Run one verification at a time per checkout because reports share paths. Never reset a shared database.

Before delivery, run [`just verify`](../../../justfile) and, on Linux, `just verify-image`. Reproduce an integration failure with `sh scripts/with-postgres.sh uv run --frozen pytest -x NODEID` using the failing pytest node ID. Keep minimized Hypothesis failures as regression cases.

Report the revision, command, exit status, test counts, failures and skips. Check that reports in `.verification/` are fresh and nonempty. Quote any failing case and rerun the original command after fixing it. Keep the reports. Live Receita downloads need separate evidence.
