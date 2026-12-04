#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "$0")" && pwd)
export LAB_ROOT=${LAB_ROOT:-"$HOME/.local/pg_txanchor/lab"}
export PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
export PRIMARY_PORT=${PRIMARY_PORT:-55491}
export PYTHON=${PYTHON:-/usr/bin/python3}
PG_CONFIG=$(realpath -e "$PG_CONFIG")
mkdir -p "$LAB_ROOT/evidence"
TXA2_RUN_DIR=$(mktemp -d "$LAB_ROOT/evidence/txa2-$(date -u +%Y%m%dT%H%M%SZ).XXXXXX")
export TXA2_RUN_DIR
printf 'TXA-2 evidence directory %s\n' "$TXA2_RUN_DIR"

capture_exit() {
    local status=$?
    printf 'exit_status=%s\n' "$status" > "$TXA2_RUN_DIR/exit.status"
}
trap capture_exit EXIT

{
    date -u +'%Y-%m-%dT%H:%M:%SZ'
    uname -smr
    "$PG_CONFIG" --version
    "$PG_CONFIG" --configure
    "$PYTHON" -c 'import psycopg2; print(psycopg2.__version__)'
    printf 'LAB_ROOT=%s\nPG_CONFIG=%s\nPRIMARY_PORT=%s\nPYTHON=%s\nCLIENTS=%s\nTRANSACTIONS_PER_CLIENT=%s\n' \
        "$LAB_ROOT" "$PG_CONFIG" "$PRIMARY_PORT" "$PYTHON" "${CLIENTS:-32}" "${TRANSACTIONS_PER_CLIENT:-313}"
} | tee "$TXA2_RUN_DIR/run-identity.txt"

"$PYTHON" "$LAB_DIR/capture_matrix.py" |& tee "$TXA2_RUN_DIR/matrix.log"
"$PYTHON" "$LAB_DIR/capture_dml.py" |& tee "$TXA2_RUN_DIR/application.log"
"$LAB_DIR/verify_wal_boundaries.sh" |& tee "$TXA2_RUN_DIR/boundaries.log"
"$LAB_DIR/verify_durability_rejection.sh" |& tee "$TXA2_RUN_DIR/durability.log"
printf 'result=PASS\n' | tee "$TXA2_RUN_DIR/result.txt"
