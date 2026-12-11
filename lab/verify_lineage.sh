#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "$0")" && pwd)
export PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
export TXA3_PG_SRC=${TXA3_PG_SRC:-"$HOME/.local/pg_txanchor/src/postgresql-REL_19_0"}
export TXA3_GDB=${TXA3_GDB:-gdb}
export TXA3_GDB_PREFIX=${TXA3_GDB_PREFIX:-"timeout -k 5s 85s"}
PYTHON=${PYTHON:-/usr/bin/python3}
PG_CONFIG=$(realpath -e "$PG_CONFIG")
TXA3_PG_SRC=$(realpath -e "$TXA3_PG_SRC")
ROOT=${TXA3_ROOT:?Set TXA3_ROOT to a fresh absolute directory}
SEED=${TXA3_SEED:-41031}
RUNS=${TXA3_RUNS:-20}
JOBS=${TXA3_JOBS:-2}
PORT=${TXA3_PORT:-16500}
DATA_OPTIONS=()
if [[ ${TXA3_PRUNE_SUCCESSFUL_FIXTURES:-0} == 1 ]]; then
    DATA_OPTIONS+=(--prune-successful-fixtures)
fi
if [[ ${TXA3_VERIFY_RECORDS:-0} == 1 ]]; then
    DATA_OPTIONS+=(--verify-records)
fi
case "$ROOT" in (/*) ;; (*) printf 'TXA3_ROOT must be absolute\n' >&2; exit 2 ;; esac
PINNED_PG_COMMIT=5c839a2a08b9b87a349be97371fac6c5a2873b10
if [[ -n ${TXA3_PG_COMMIT:-} ]]; then
    # An early-warning run against a later PostgreSQL commit must name that commit.
    test "$(git -C "$TXA3_PG_SRC" rev-parse HEAD)" = "$TXA3_PG_COMMIT"
else
    test "$(git -C "$TXA3_PG_SRC" rev-parse HEAD)" = "$PINNED_PG_COMMIT"
    test "$(git -C "$TXA3_PG_SRC" rev-parse 'REL_19_0^{commit}')" = "$PINNED_PG_COMMIT"
fi
test -z "$(git -C "$TXA3_PG_SRC" status --porcelain)"
test "$RUNS" -ge 20
mkdir "$ROOT"
bin=$("$PG_CONFIG" --bindir)
{
    printf 'seed=%s\nruns=%s\njobs=%s\nport=%s\nverify_records=%s\n' \
        "$SEED" "$RUNS" "$JOBS" "$PORT" "${TXA3_VERIFY_RECORDS:-0}"
    printf 'pg_source=%s\npostgresql_commit=%s\n' "$TXA3_PG_SRC" "$(git -C "$TXA3_PG_SRC" rev-parse HEAD)"
    date -u +'%Y-%m-%dT%H:%M:%SZ'
    uname -smr
    "$PG_CONFIG" --configure
    "$bin/postgres" --version
    sha256sum "$bin/postgres" "$bin/pg_waldump" "$("$PG_CONFIG" --pkglibdir)/pg_txanchor.so"
    printf 'TXA3_GDB=%s\nTXA3_GDB_PREFIX=%s\n' "$TXA3_GDB" "$TXA3_GDB_PREFIX"
} | tee "$ROOT/build-identity.txt"
"$PYTHON" -B "$LAB_DIR/verify_lineage.py" --root "$ROOT/matrix" --port "$PORT" \
    --seed "$SEED" --runs "$RUNS" --jobs "$JOBS" --controls "${DATA_OPTIONS[@]}" |& tee "$ROOT/matrix.log"
"$PYTHON" -B "$LAB_DIR/audit_lineage.py" "$ROOT/matrix" \
    --case-counts "$ROOT/case-counts.tsv" | tee "$ROOT/audit.json"
