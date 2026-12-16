#!/bin/sh
set -eu

container=
trap 'if [ -n "$container" ]; then docker rm -f "$container" >/dev/null; fi' EXIT
trap 'exit 1' HUP INT TERM

container=$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=postgres postgres:16-alpine)
port=$(docker port "$container" 5432/tcp)
export CNPJ_TEST_PG_PORT="${port##*:}" CNPJ_TEST_PG_CONTAINER="$container"
unset PGHOSTADDR PGSERVICE DATABASE_URL CNPJ_TEST_IMAGE PYTEST_ADDOPTS
for attempt in $(seq 1 60); do
    if docker exec "$container" pg_isready -q -U postgres -h 127.0.0.1; then
        "$@"
        exit 0
    fi
    sleep 1
done
echo "PostgreSQL did not start within 60 attempts" >&2
exit 1
