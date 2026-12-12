#!/usr/bin/env bash
set -euo pipefail

LAB_ROOT=${LAB_ROOT:-"$HOME/.local/pg_txanchor/lab"}
PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
PRIMARY_PORT=${PRIMARY_PORT:-15491}
STANDBY_PORT=${STANDBY_PORT:-15492}
TIMEOUT_SECONDS=${TIMEOUT_SECONDS:-30}
BIN=$("$PG_CONFIG" --bindir)
export PATH="$BIN:$PATH"
EVIDENCE="$LAB_ROOT/evidence"
mkdir -p "$EVIDENCE"
op_id="txa1-$(date -u +%Y%m%dT%H%M%SZ)-$RANDOM"

primary_result=$(psql -XAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$PRIMARY_PORT" -d txanchor_lab <<SQL
BEGIN;
INSERT INTO txa1_receipts(op_id, payload) VALUES ('$op_id', 'physical-replay-proof');
SELECT txanchor.probe_version();
COMMIT;
SELECT pg_current_wal_flush_lsn();
SQL
)
target_lsn=$(printf '%s\n' "$primary_result" | tail -n 1)

deadline=$((SECONDS + TIMEOUT_SECONDS))
while :; do
  replay_lsn=$(psql -XAt -h 127.0.0.1 -p "$STANDBY_PORT" -d txanchor_lab \
    -c "SELECT COALESCE(pg_last_wal_replay_lsn(), '0/0'::pg_lsn);")
  reached=$(psql -XAt -h 127.0.0.1 -p "$STANDBY_PORT" -d txanchor_lab \
    -c "SELECT '$replay_lsn'::pg_lsn >= '$target_lsn'::pg_lsn;")
  [[ "$reached" == t ]] && break
  (( SECONDS < deadline )) || { echo "standby replay timeout at $replay_lsn, target $target_lsn" >&2; exit 1; }
  sleep 0.1
done

row=$(psql -XAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$STANDBY_PORT" -d txanchor_lab \
  -c "SELECT op_id || '|' || payload FROM txa1_receipts WHERE op_id = '$op_id';")
[[ "$row" == "$op_id|physical-replay-proof" ]]

out="$EVIDENCE/replay-$op_id.txt"
{
  printf 'result=PASS\n'
  printf 'operation_id=%s\n' "$op_id"
  printf 'target_flush_lsn=%s\n' "$target_lsn"
  printf 'standby_replay_lsn=%s\n' "$replay_lsn"
  printf 'standby_row=%s\n' "$row"
  psql -XAt -h 127.0.0.1 -p "$PRIMARY_PORT" postgres -c \
    "SELECT 'primary|' || system_identifier || '|' || pg_is_in_recovery() FROM pg_control_system();"
  psql -XAt -h 127.0.0.1 -p "$STANDBY_PORT" postgres -c \
    "SELECT 'standby|' || system_identifier || '|' || pg_is_in_recovery() FROM pg_control_system();"
} | tee "$out"
