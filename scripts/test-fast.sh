#!/bin/sh
set -eu
unset PYTEST_ADDOPTS
exec uv run --frozen pytest --ignore=tests/integration --ignore=tests/test_docker_recovery.py --junitxml=.verification/fast.xml
