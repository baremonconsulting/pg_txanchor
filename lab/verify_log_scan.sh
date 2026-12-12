#!/usr/bin/env bash
# Crash two client backends of a throwaway server on purpose and check that
# lab/scan_server_logs.py reports exactly these two crashes: a backend terminated by
# SIGSEGV ("was terminated by signal 11") and a backend that exits with code 2 after
# SIGQUIT ("exited with exit code 2"). The check fails when the scan misses either crash
# or reports another unknown line, for example after a PostgreSQL release words these
# messages differently.
set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
CANARY_ROOT=${CANARY_ROOT:-"$HOME/.local/pg_txanchor/log-scan-canary"}
CANARY_PORT=${CANARY_PORT:-15541}
PG_TAG=${PG_TAG:-}
PYTHON=${PYTHON:-/usr/bin/python3}
PG_CONFIG=$(realpath -e "$PG_CONFIG")
BIN=$("$PG_CONFIG" --bindir)
DATA="$CANARY_ROOT/data"
LOG="$CANARY_ROOT/log/server.log"
SCAN="$CANARY_ROOT/scan.out"

refuse() {
  printf 'REFUSE: %s\n' "$*" >&2
  exit 2
}

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

# The deliberate crashes must stay out of the logs that the other scans read, and logs of
# an earlier run out of this one.
mkdir -p "$CANARY_ROOT"
[[ -z $(ls -A "$CANARY_ROOT") ]] || refuse "$CANARY_ROOT is not empty"
"$PYTHON" "$REPO_ROOT/lab/loopback_ports.py" "$CANARY_PORT" || refuse "the canary port is unavailable"

ulimit -c 0
"$BIN/initdb" -D "$DATA" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=trust \
  > "$CANARY_ROOT/initdb.out"
cat >> "$DATA/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $CANARY_PORT
unix_socket_directories = ''
EOF
mkdir -p "$CANARY_ROOT/log"
# On failure, stop the server and show what it logged.
trap 'if (($? != 0)); then "$BIN/pg_ctl" -D "$DATA" -m immediate -w stop >/dev/null 2>&1 || true; cat "$LOG" >&2 2>/dev/null || true; fi' EXIT
"$BIN/pg_ctl" -D "$DATA" -l "$LOG" -w start > /dev/null

query() {
  "$BIN/psql" -XAtq -h 127.0.0.1 -p "$CANARY_PORT" -d postgres -c "$1"
}

# After a crash the postmaster restarts every server process, so a new checkpointer shows
# that it has handled the crash. A second crash before that could hide the first one: the
# postmaster logs only the first crash until it has restarted.
checkpointer() {
  query "SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'" 2>/dev/null || true
}

crash() {
  local signal=$1 name=$2 before after="" client pid=""
  before=$(checkpointer)
  [[ -n $before ]] || fail "no checkpointer runs before the $name crash"
  PGAPPNAME=$name "$BIN/psql" -XAtq -h 127.0.0.1 -p "$CANARY_PORT" -d postgres -c 'SELECT pg_sleep(60)' \
    > "$CANARY_ROOT/$name.out" 2>&1 &
  client=$!
  for _ in {1..300}; do
    pid=$(query "SELECT pid FROM pg_stat_activity WHERE application_name = '$name'" || true)
    [[ -n $pid ]] && break
    sleep 0.1
  done
  [[ -n $pid ]] || fail "the $name backend did not start"
  kill "-$signal" "$pid"
  wait "$client" || true
  for _ in {1..600}; do
    after=$(checkpointer)
    [[ -n $after && $after != "$before" ]] && break
    sleep 0.1
  done
  [[ -n $after && $after != "$before" ]] || fail "the server did not restart after the $name crash"
  printf '%s\n' "$pid"
}

segv=$(crash SEGV segv-victim)
quit=$(crash QUIT quit-victim)
"$BIN/pg_ctl" -D "$DATA" -m fast -w stop > /dev/null

# Without GitHub annotations: these findings are expected and must not mark the run.
status=0
env -u GITHUB_ACTIONS -u GITHUB_STEP_SUMMARY "$PYTHON" "$REPO_ROOT/lab/scan_server_logs.py" \
  --known-issues "$REPO_ROOT/lab/known_server_log_issues.json" --pg-ref "$PG_TAG" \
  --label "deliberate crashes" "$CANARY_ROOT/log" > "$SCAN" 2>&1 || status=$?
cat "$SCAN"
mapfile -t unknown < <(grep -F ': UNKNOWN: ' "$SCAN" || true)
expected=(
  "client backend (PID $segv) was terminated by signal 11"
  "client backend (PID $quit) exited with exit code 2"
)
((status == 1)) || fail "the scan exited with status $status, not 1"
((${#unknown[@]} == 2)) || fail "the scan reported ${#unknown[@]} unknown line(s), not 2"
for i in 0 1; do
  [[ ${unknown[i]} == *" LOG:  ${expected[i]}"* ]] || fail "the scan did not report: ${expected[i]}"
done
printf 'The server log scan reported both deliberate crashes: %s; %s\n' "${expected[@]}"
