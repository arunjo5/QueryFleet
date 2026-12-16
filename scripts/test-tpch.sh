#!/bin/sh
# Keep generation and the oracle outside the engine process.
set -eu
cd "$(dirname "$0")/.."
case "$#:${1:-}" in
    0:|1:--cluster|1:--recovery|1:--chaos) mode=${1:-} ;;
    *) echo "usage: $0 [--cluster|--recovery|--chaos]" >&2; exit 2 ;;
esac

venv=data/duckdb-env
if [ ! -x "$venv/bin/python" ]; then
    python3 -m venv "$venv"
fi
python="$venv/bin/python"
if ! "$python" -c 'import duckdb; assert duckdb.__version__ == "1.4.4"' 2>/dev/null; then
    "$python" -m pip install --disable-pip-version-check --only-binary=:all: duckdb==1.4.4
fi
"$python" scripts/tpch.py

export QUERYFLEET_SF1="$PWD/data"
if [ "$mode" = --recovery ] || [ "$mode" = --chaos ]; then
    worker_dir=$(mktemp -d "${TMPDIR:-/tmp}/queryfleet-test.XXXXXXXX")
    trap 'rm -rf "$worker_dir"' EXIT
    go build -o "$worker_dir/worker" ./cmd/worker
    if [ "$mode" = --chaos ]; then
        export QUERYFLEET_CHAOS_WORKER="$worker_dir/worker"
        export QUERYFLEET_CHAOS_SEED="${QUERYFLEET_CHAOS_SEED:-42}"
        export QUERYFLEET_CHAOS_RUNS="${QUERYFLEET_CHAOS_RUNS:-100}"
        log=$(mktemp "$QUERYFLEET_SF1/chaos-log.XXXXXXXX")
        echo "Full test log in $log"
        # POSIX sh only reports the last pipeline command's exit status.
        (
            go test -count=1 -timeout=2h -v -run '^TestTPCHChaos$' ./tests/integration &&
                touch "$worker_dir/passed"
        ) 2>&1 | tee "$log" | awk '/seed=|worker kills recovered|^ok[[:space:]]/ { print; fflush() }'
        if [ ! -f "$worker_dir/passed" ]; then
            sed '/^--- FAIL/,$d' "$log" | tail -n 25 >&2
            exit 1
        fi
        exit 0
    fi
    export QUERYFLEET_RECOVERY_WORKER="$worker_dir/worker"
elif [ "$mode" = --cluster ]; then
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
go test -count=1 -timeout=20m -v -run '^TestTPCHSF1$' ./tests/integration
