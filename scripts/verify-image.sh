#!/bin/sh
set -eu

tag="cnpj-recovery:verify-$(uv run --frozen python -c 'import sys, uuid; sys.stdout.write(uuid.uuid4().hex)')"
docker build -t "$tag" .
trap 'docker image rm "$tag" >/dev/null' EXIT
trap 'exit 1' HUP INT TERM
sh scripts/with-postgres.sh env CNPJ_TEST_IMAGE="$tag" uv run --frozen pytest tests/test_docker_recovery.py --junitxml=.verification/image.xml
