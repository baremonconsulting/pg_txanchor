#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd)
LAB_ROOT=${LAB_ROOT:-"$HOME/.local/pg_txanchor/lab"}
PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
PRIMARY_PORT=${PRIMARY_PORT:-15491}
STANDBY_PORT=${STANDBY_PORT:-15492}
PYTHON=${PYTHON:-/usr/bin/python3}
PG_CONFIG=$(realpath -e "$PG_CONFIG")
PRIMARY="$LAB_ROOT/primary"
STANDBY="$LAB_ROOT/standby"
EVIDENCE="$LAB_ROOT/evidence"
LAB_CONFIG="$LAB_ROOT/lab.conf"
BIN=$("$PG_CONFIG" --bindir)
export PATH="$BIN:$PATH"
mkdir -p "$LAB_ROOT" "$EVIDENCE"

refuse() {
  printf 'REFUSE: %s\n' "$*" >&2
  exit 2
}

if [[ -f "$LAB_CONFIG" ]]; then
  [[ $(wc -l < "$LAB_CONFIG") -eq 3 ]] || refuse "invalid $LAB_CONFIG"
  grep -Fxq "pg_config=$PG_CONFIG" "$LAB_CONFIG" || refuse "PG_CONFIG differs from existing lab"
  grep -Fxq "primary_port=$PRIMARY_PORT" "$LAB_CONFIG" || refuse "PRIMARY_PORT differs from existing lab"
  grep -Fxq "standby_port=$STANDBY_PORT" "$LAB_CONFIG" || refuse "STANDBY_PORT differs from existing lab"
elif [[ -f "$PRIMARY/PG_VERSION" || -f "$STANDBY/PG_VERSION" ]]; then
  refuse "existing clusters lack lab.conf; use a fresh LAB_ROOT"
fi

# Lab servers listen on fixed ports outside the Linux ephemeral port range: a client
# connection can take such a port while its server is stopped. Check the ports before
# lab.conf or any cluster is created, and check that the port of each server this run
# starts is free. The durability controls listen on PRIMARY_PORT + 20 and + 21 and the
# boundary controls on PRIMARY_PORT + 30 to + 32; they check that their ports are free
# when they start.
[[ $PRIMARY_PORT =~ ^[1-9][0-9]*$ && $STANDBY_PORT =~ ^[1-9][0-9]*$ ]] ||
  refuse "PRIMARY_PORT and STANDBY_PORT must be port numbers"
"$PYTHON" "$REPO_ROOT/lab/loopback_ports.py" --range-only "$PRIMARY_PORT" "$STANDBY_PORT" \
  $((PRIMARY_PORT + 20)) $((PRIMARY_PORT + 21)) \
  $((PRIMARY_PORT + 30)) $((PRIMARY_PORT + 31)) $((PRIMARY_PORT + 32)) ||
  refuse "lab ports must lie outside the Linux ephemeral port range"
stopped_ports=()
pg_ctl -D "$PRIMARY" status >/dev/null 2>&1 || stopped_ports+=("$PRIMARY_PORT")
pg_ctl -D "$STANDBY" status >/dev/null 2>&1 || stopped_ports+=("$STANDBY_PORT")
if ((${#stopped_ports[@]} > 0)); then
  "$PYTHON" "$REPO_ROOT/lab/loopback_ports.py" "${stopped_ports[@]}" || refuse "a lab port is in use"
fi

if [[ ! -f "$LAB_CONFIG" ]]; then
  {
    printf 'pg_config=%s\n' "$PG_CONFIG"
    printf 'primary_port=%s\n' "$PRIMARY_PORT"
    printf 'standby_port=%s\n' "$STANDBY_PORT"
  } > "$LAB_CONFIG"
  chmod 600 "$LAB_CONFIG"
fi

assert_server() {
  local data_dir=$1 port=$2 expected_recovery=$3
  local actual_data actual_port actual_recovery
  actual_data=$(psql -XAt -h 127.0.0.1 -p "$port" postgres -c 'SHOW data_directory;')
  actual_port=$(psql -XAt -h 127.0.0.1 -p "$port" postgres -c 'SHOW port;')
  actual_recovery=$(psql -XAt -h 127.0.0.1 -p "$port" postgres -c 'SELECT pg_is_in_recovery();')
  [[ $(realpath -e "$actual_data") == $(realpath -e "$data_dir") ]] || refuse "port $port is not $data_dir"
  [[ "$actual_port" == "$port" ]] || refuse "server reports unexpected port $actual_port"
  [[ "$actual_recovery" == "$expected_recovery" ]] || refuse "server on port $port has unexpected recovery role"
}

if [[ ! -f "$PRIMARY/PG_VERSION" ]]; then
  initdb -D "$PRIMARY" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=trust
  cat >> "$PRIMARY/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $PRIMARY_PORT
wal_level = replica
max_wal_senders = 5
max_replication_slots = 5
max_prepared_transactions = 5
wal_keep_size = '128MB'
hot_standby = on
fsync = on
synchronous_commit = on
EOF
  cat >> "$PRIMARY/pg_hba.conf" <<'EOF'
host replication replicator 127.0.0.1/32 trust
host all all 127.0.0.1/32 trust
EOF
fi

pg_ctl -D "$PRIMARY" status >/dev/null 2>&1 || pg_ctl -D "$PRIMARY" -l "$EVIDENCE/primary.log" start -w
assert_server "$PRIMARY" "$PRIMARY_PORT" f
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$PRIMARY_PORT" postgres <<'SQL'
SELECT 'CREATE ROLE replicator WITH REPLICATION LOGIN'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') \gexec
SELECT 'CREATE DATABASE txanchor_lab'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'txanchor_lab') \gexec
SQL

make -C "$REPO_ROOT" clean PG_CONFIG="$PG_CONFIG"
make -C "$REPO_ROOT" all PG_CONFIG="$PG_CONFIG"
make -C "$REPO_ROOT" install PG_CONFIG="$PG_CONFIG"
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$PRIMARY_PORT" -d txanchor_lab <<'SQL'
CREATE EXTENSION IF NOT EXISTS pg_txanchor;
SELECT 'ALTER EXTENSION pg_txanchor UPDATE'
FROM pg_available_extensions
WHERE name = 'pg_txanchor' AND installed_version <> default_version
\gexec
CREATE TABLE IF NOT EXISTS txa1_receipts (
    op_id text PRIMARY KEY,
    payload text NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO txa1_receipts(op_id, payload)
SELECT 'seed-' || g, md5(g::text)
FROM generate_series(1, 1000) AS g
ON CONFLICT DO NOTHING;
SQL

if [[ ! -f "$STANDBY/PG_VERSION" ]]; then
  pg_basebackup -h 127.0.0.1 -p "$PRIMARY_PORT" -U replicator \
    -D "$STANDBY" -R -X stream -c fast -l txanchor-txa1
  cat >> "$STANDBY/postgresql.conf" <<EOF
port = $STANDBY_PORT
listen_addresses = '127.0.0.1'
hot_standby = on
EOF
fi
pg_ctl -D "$STANDBY" status >/dev/null 2>&1 || pg_ctl -D "$STANDBY" -l "$EVIDENCE/standby.log" start -w
assert_server "$STANDBY" "$STANDBY_PORT" t

{
  date -u +'%Y-%m-%dT%H:%M:%SZ'
  "$BIN/postgres" --version
  "$PG_CONFIG" --configure
  printf 'pg_config=%s\n' "$PG_CONFIG"
  printf 'primary_port=%s\nstandby_port=%s\n' "$PRIMARY_PORT" "$STANDBY_PORT"
  psql -XAt -h 127.0.0.1 -p "$PRIMARY_PORT" postgres -c \
    "SELECT system_identifier, pg_is_in_recovery() FROM pg_control_system();"
  psql -XAt -h 127.0.0.1 -p "$STANDBY_PORT" postgres -c \
    "SELECT system_identifier, pg_is_in_recovery() FROM pg_control_system();"
} | tee "$EVIDENCE/lab-identity.txt"

printf 'TXAnchor PG19 lab ready: primary=%s standby=%s\n' "$PRIMARY_PORT" "$STANDBY_PORT"
