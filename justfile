# CNPJ Data Pipeline

# Install dependencies
install:
    uv sync

# Start PostgreSQL
up:
    docker compose up -d postgres

# Stop PostgreSQL
down:
    docker compose down

# Enter database shell
db:
    docker exec -it cnpj-pipeline-postgres psql -U postgres -d cnpj

# Run pipeline once
run *ARGS:
    uv run python main.py {{ARGS}}

# Reset database (delete all data)
reset:
    docker compose down -v && docker compose up -d postgres

# Lint code
lint:
    sh scripts/lint.sh
    uv run --frozen ruff check .

# Format code
format:
    uv run ruff format .

# Run tests with coverage (requires PostgreSQL)
test:
    uv run --frozen pytest --cov

# Check Python types strictly
typecheck:
    uv run --frozen pyright
    uv run --frozen basedpyright --warnings --project basedpyrightconfig.json

# Run all checks (lint, format, typecheck, test)
check:
    uv run --frozen basedpyright --warnings --project basedpyrightconfig.json
    sh scripts/lint.sh
    uv run --frozen ruff check . && uv run --frozen ruff format --check . && uv run --frozen pyright && uv run --frozen pytest --cov --junitxml=.verification/check.xml

check-fast: lint typecheck
    uv run --frozen ruff format --check .
    sh scripts/test-fast.sh

verify:
    sh scripts/check-mutations.sh
    sh scripts/with-postgres.sh "{{just_executable()}}" check

# Data quality report. Only check digits are sampled; --full scans those too.
# Requires DATABASE_URL pointing at a populated CNPJ database.
data-quality-report *ARGS:
    uv run python scripts/data_quality_report.py {{ARGS}}

# Test a Linux Docker image against local PostgreSQL on port 5435
test-docker IMAGE:
    CNPJ_TEST_IMAGE={{quote(IMAGE)}} uv run --frozen pytest tests/test_docker_recovery.py

verify-recovery:
    sh scripts/with-postgres.sh uv run --frozen pytest tests/integration/test_cli_recovery.py tests/test_parquet_pipeline.py tests/test_parquet_writer.py tests/integration/test_postgres_interruption.py tests/integration/test_postgres_pipeline.py tests/integration/test_postgres_zip_completion.py tests/integration/test_ecf_refresh.py --junitxml=.verification/recovery.xml

verify-parity:
    sh scripts/with-postgres.sh uv run --frozen pytest tests/integration/test_output_parity.py --junitxml=.verification/parity.xml

verify-mutations:
    sh scripts/check-mutations.sh

verify-properties:
    sh scripts/with-postgres.sh uv run --frozen pytest tests/test_properties.py tests/test_architecture.py tests/integration/test_stateful_recovery.py --junitxml=.verification/properties.xml

verify-image:
    sh scripts/verify-image.sh

verify-changed base="origin/main":
    uv run --frozen python scripts/verify_changed.py "{{just_executable()}}" {{quote(base)}}

# Run a selected test locally and review the generated files under tests/expected before committing.
[positional-arguments]
record-expects +tests:
    sh scripts/with-postgres.sh uv run --frozen pytest --record-expects "$@"
