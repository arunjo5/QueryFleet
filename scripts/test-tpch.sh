#!/bin/sh
# Keep generation and the oracle outside the engine process.
set -eu
cd "$(dirname "$0")/.."
venv=data/duckdb-env
if [ ! -x "$venv/bin/python" ]; then
    python3 -m venv "$venv"
fi
python="$venv/bin/python"
if ! "$python" -c 'import duckdb; assert duckdb.__version__ == "1.4.4"' 2>/dev/null; then
    "$python" -m pip install --disable-pip-version-check --only-binary=:all: duckdb==1.4.4
fi
"$python" scripts/tpch.py
QUERYFLEET_SF1="$PWD/data" go test -count=1 -timeout=20m -v -run '^TestTPCHSF1$' ./tests/integration
