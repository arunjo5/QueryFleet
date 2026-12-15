#!/bin/sh
# Keep generation and the oracle outside the engine process.
set -eu
cd "$(dirname "$0")/.."
if [ "$#" -gt 0 ] && [ "$*" != "--cluster" ] && [ "$*" != "--recovery" ]; then
    echo "usage: $0 [--cluster|--recovery]" >&2
    exit 2
fi

venv=data/duckdb-env
if [ ! -x "$venv/bin/python" ]; then
    python3 -m venv "$venv"
fi
python="$venv/bin/python"
if ! "$python" -c 'import duckdb; assert duckdb.__version__ == "1.4.4"' 2>/dev/null; then
    "$python" -m pip install --disable-pip-version-check --only-binary=:all: duckdb==1.4.4
fi
"$python" scripts/tpch.py

if [ "${1:-}" = --recovery ]; then
    worker_dir=$(mktemp -d)
    trap 'rm -rf "$worker_dir"' EXIT
    export QUERYFLEET_RECOVERY_WORKER="$worker_dir/worker"
    go build -o "$QUERYFLEET_RECOVERY_WORKER" ./cmd/worker
elif [ "${1:-}" = --cluster ]; then
    export QUERYFLEET_DATA="$PWD/data/tpch-sf1" QUERYFLEET_PORT=0
    project="queryfleet-test-$$"
    compose() { docker compose -p "$project" "$@"; }
    cleanup() {
        if [ "$?" -ne 0 ]; then compose logs --tail=40 >&2 || true; fi
        compose down
    }
    trap cleanup EXIT
    trap 'exit 1' INT TERM
    export QUERYFLEET_WORKERS="${QUERYFLEET_WORKERS:-4}"
    compose up --build -d --scale worker="$QUERYFLEET_WORKERS"
    compose exec -T coordinator coordinator -status -wait-workers "$QUERYFLEET_WORKERS" -timeout 45s
    QUERYFLEET_ADDR=$(compose port coordinator 50051)
    : "${QUERYFLEET_ADDR:?missing coordinator port}"
    export QUERYFLEET_ADDR
fi
QUERYFLEET_SF1="$PWD/data" go test -count=1 -timeout=20m -v -run '^TestTPCHSF1$' ./tests/integration
