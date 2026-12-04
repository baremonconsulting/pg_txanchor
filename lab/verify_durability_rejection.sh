#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "$0")" && pwd)
export LAB_ROOT=${LAB_ROOT:-"$HOME/.local/pg_txanchor/lab"}
export PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
export PRIMARY_PORT=${PRIMARY_PORT:-55491}
export PYTHON=${PYTHON:-/usr/bin/python3}
if [[ -z "${TXA2_RUN_DIR:-}" ]]; then
    mkdir -p "$LAB_ROOT/evidence"
    TXA2_RUN_DIR=$(mktemp -d "$LAB_ROOT/evidence/txa2-durability.XXXXXX")
fi
export TXA2_RUN_DIR
exec "$PYTHON" "$LAB_DIR/capture_durability.py"
