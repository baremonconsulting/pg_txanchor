#!/usr/bin/env bash
# Start a PostgreSQL server of a release that the extension build is not qualified for, with
# pg_txanchor preloaded, as after a minor update of the server packages, and check that the
# server starts and refuses capture and protected reads. PG_CONFIG names that server, in a
# disposable installation: the extension files are copied into it from the installation that
# QUALIFIED_PG_CONFIG names, where the extension was built and installed, and stay there. The
# check fails unless every arm call returns UNSUPPORTED:SERVER_VERSION_UNQUALIFIED, also after
# a late load without preload, validate() returns UNSUPPORTED without replay or history, and
# history() returns HISTORY_UNKNOWN. negotiate() must report the release as the state of the
# contract, and the laboratory client must be refused by its negotiation statement, before it
# calls arm or validate. With UNQUALIFIED_GDB_PREFIX set, it also checks with gdb that the
# postmaster holds no hook and no transaction callback of the library.
set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_CONFIG=${PG_CONFIG:?PG_CONFIG must name the pg_config of the unqualified server}
QUALIFIED_PG_CONFIG=${QUALIFIED_PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
UNQUALIFIED_ROOT=${UNQUALIFIED_ROOT:-"$HOME/.local/pg_txanchor/unqualified-server"}
UNQUALIFIED_PORT=${UNQUALIFIED_PORT:-15542}
PG_TAG=${PG_TAG:-}
PYTHON=${PYTHON:-/usr/bin/python3}
PG_CONFIG=$(realpath -e "$PG_CONFIG")
QUALIFIED_PG_CONFIG=$(realpath -e "$QUALIFIED_PG_CONFIG")
BIN=$("$PG_CONFIG" --bindir)
DATA="$UNQUALIFIED_ROOT/data"
LOG="$UNQUALIFIED_ROOT/log/server.log"
REFUSED=UNSUPPORTED:SERVER_VERSION_UNQUALIFIED
WARNING='WARNING:  TXAnchor capture is disabled on this PostgreSQL release'

refuse() {
  printf 'REFUSE: %s\n' "$*" >&2
  exit 2
}

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

# PG_VERSION_NUM of the installation that a pg_config belongs to.
version_num() {
  local header
  header="$("$1" --includedir-server)/pg_config.h"
  [[ -r $header ]] || return 0
  sed -n 's/^#define PG_VERSION_NUM \([0-9][0-9]*\)$/\1/p' "$header"
}

[[ $(id -u) != 0 ]] || refuse "run the check as an unprivileged user, with PG_CONFIG in a disposable installation"
qualified=$(version_num "$QUALIFIED_PG_CONFIG")
unqualified=$(version_num "$PG_CONFIG")
[[ $qualified =~ ^[0-9]+$ && $unqualified =~ ^[0-9]+$ ]] ||
  refuse "PG_VERSION_NUM of both installations is unreadable"
[[ $unqualified != "$qualified" ]] || refuse "the server is the qualified release $qualified"
((unqualified / 10000 == qualified / 10000)) ||
  refuse "the server $unqualified is not a release of major version $((qualified / 10000))"

# Logs of an earlier run must stay out of this one.
mkdir -p "$UNQUALIFIED_ROOT"
[[ -z $(ls -A "$UNQUALIFIED_ROOT") ]] || refuse "$UNQUALIFIED_ROOT is not empty"
"$PYTHON" "$REPO_ROOT/lab/loopback_ports.py" "$UNQUALIFIED_PORT" || refuse "the port is unavailable"

# A minor update of the server packages leaves the library and SQL files of the extension.
# Files of another pg_txanchor build in the server's installation are not replaced.
library=$("$QUALIFIED_PG_CONFIG" --pkglibdir)/pg_txanchor.so
extension=$("$QUALIFIED_PG_CONFIG" --sharedir)/extension
server_library=$("$PG_CONFIG" --pkglibdir)/pg_txanchor.so
server_extension=$("$PG_CONFIG" --sharedir)/extension
for target in "$server_library" "$server_extension"/pg_txanchor.control "$server_extension"/pg_txanchor--*.sql; do
  [[ -e $target ]] || continue
  source=$extension/${target##*/}
  [[ $target != "$server_library" ]] || source=$library
  cmp -s "$source" "$target" ||
    refuse "$target belongs to another pg_txanchor build; give PG_CONFIG a disposable installation"
done
install -m 755 "$library" "$server_library"
install -m 644 "$extension/pg_txanchor.control" "$extension"/pg_txanchor--*.sql "$server_extension/"
sha256sum "$library" "$server_library" > "$UNQUALIFIED_ROOT/library.sha256"

ulimit -c 0
"$BIN/initdb" -D "$DATA" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=trust \
  > "$UNQUALIFIED_ROOT/initdb.out"
cat >> "$DATA/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $UNQUALIFIED_PORT
unix_socket_directories = ''
shared_preload_libraries = 'pg_txanchor'
EOF
mkdir -p "$UNQUALIFIED_ROOT/log"
# Stop the server on every exit; on failure, show what it logged.
trap 'status=$?; "$BIN/pg_ctl" -D "$DATA" -m fast -w stop >/dev/null 2>&1 || true; if ((status != 0)); then cat "$LOG" >&2 2>/dev/null || true; fi' EXIT
"$BIN/pg_ctl" -D "$DATA" -l "$LOG" -w -t 60 start > /dev/null ||
  fail "the server did not start with pg_txanchor preloaded"

query() {
  "$BIN/psql" -XAtq -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$UNQUALIFIED_PORT" -d "$1" -c "$2"
}

session() {
  "$BIN/psql" -XAtq -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "$UNQUALIFIED_PORT" -d "$1"
}

[[ $(query postgres 'SHOW server_version_num') == "$unqualified" ]] ||
  fail "the server does not report server_version_num $unqualified"
grep -Fq "$WARNING" "$LOG" || fail "the server did not log: $WARNING"
grep -Fq "the server reports server_version_num $unqualified" "$LOG" ||
  fail "the server log does not name server_version_num $unqualified"

# Extension versions 0.2.0, 0.3.0 and 0.5.0 bind txanchor.arm to each of the three C entry
# points. The application write commits; no token is issued.
check_capture() {
  local database=$1 version=$2 output
  query postgres "CREATE DATABASE $database" > /dev/null
  query "$database" "CREATE EXTENSION pg_txanchor VERSION '$version'" > /dev/null
  output=$(session "$database" <<'SQL'
CREATE TABLE txa36_writes(id integer);
BEGIN;
SELECT txanchor.arm('txa36-check');
INSERT INTO txa36_writes VALUES (1);
SELECT txanchor.capture_write('txa36-check', 'op-1', 'payload');
COMMIT;
SELECT txanchor.take_commit_token('txa36-check');
SELECT count(*) FROM txa36_writes;
SQL
  ) || fail "the capture session of extension version $version failed"
  [[ $output == "$(printf '%s\n' "$REFUSED" UNAVAILABLE:REQUEST_MISMATCH UNAVAILABLE:NO_TOKEN 1)" ]] ||
    fail "extension version $version returned: ${output//$'\n'/ }"
  printf 'extension %s: %s\n' "$version" "${output//$'\n'/ }" >> "$UNQUALIFIED_ROOT/result.txt"
}

check_capture txa36_v020 0.2.0
check_capture txa36_v030 0.3.0
check_capture txa36_v050 0.5.0

# TXA-44 T28: extension version 0.6.0 adds arm(text, text), which refuses for the same
# reason, and the library defines the reported parameter pg_txanchor.commit_token only on
# the qualified release.
query postgres "CREATE DATABASE txa36_v060" > /dev/null
query txa36_v060 "CREATE EXTENSION pg_txanchor VERSION '0.6.0'" > /dev/null
report=$(session txa36_v060 <<'SQL'
BEGIN;
SELECT txanchor.arm('txa44-report', 'report');
ROLLBACK;
SELECT pg_catalog.current_setting('pg_txanchor.commit_token', true) IS NULL;
SQL
) || fail "the report session of extension version 0.6.0 failed"
[[ $report == "$(printf '%s\n' "$REFUSED" t)" ]] ||
  fail "report delivery of extension version 0.6.0 returned: ${report//$'\n'/ }"
printf 'report delivery (extension 0.6.0): %s, pg_txanchor.commit_token absent\n' "$REFUSED" \
  >> "$UNQUALIFIED_ROOT/result.txt"

# Extension version 0.7.0 adds negotiate(). It reports the release as the state of the
# contract, as data and not as an error, offers no capability word, and still names the
# backend. Its diagnostics name the release that the library was built for.
query postgres "CREATE DATABASE txa60_v070" > /dev/null
query txa60_v070 "CREATE EXTENSION pg_txanchor VERSION '0.7.0'" > /dev/null
negotiated=$(query txa60_v070 "SELECT answer #>> '{contracts,txa-physical/1,state}', answer -> 'capabilities',
    answer -> 'arming_modes', (answer #>> '{incarnation,backend_pid}')::integer = pg_backend_pid(),
    answer #>> '{diagnostics,library_server_version_num}'
  FROM (SELECT txanchor.negotiate()::jsonb AS answer) AS negotiation")
[[ $negotiated == "SERVER_VERSION_UNQUALIFIED|[]|[\"explicit\"]|t|$qualified" ]] ||
  fail "negotiate() returned: $negotiated"
printf 'negotiate() (extension 0.7.0): state SERVER_VERSION_UNQUALIFIED, no capability word, library built for server_version_num %s\n' \
  "$qualified" >> "$UNQUALIFIED_ROOT/result.txt"

# The laboratory client opens a writer session and a reader session. Each must be refused with
# UNSUPPORTED:SERVER_VERSION_UNQUALIFIED after one statement, the negotiation statement.
check_client() {
  "$PYTHON" "$REPO_ROOT/lab/verify_unqualified_client.py" --pg-config "$PG_CONFIG" --data "$DATA" --log "$LOG" \
    --port "$UNQUALIFIED_PORT" --database txa60_v070 --root "$UNQUALIFIED_ROOT/client" --phase "$1" \
    >> "$UNQUALIFIED_ROOT/result.txt" || fail "the laboratory client was not refused by its negotiation ($1)"
}

check_client preload

# The read functions do not use the internals that the version check protects.
# The read functions refuse as well, because their replay and history reads rest on recovery
# behaviour that was verified only on the qualified release. validate() still reports the
# identity of the backend. The server is a primary, where a qualified build answers
# TOPOLOGY_CHANGED, CLUSTER_MISMATCH and OBSERVED.
capabilities=$(query txa36_v050 'SELECT txanchor.capabilities()')
[[ $capabilities == pg_txanchor/0.5.0\ * ]] || fail "capabilities() returned: $capabilities"
history=$(query txa36_v050 'SELECT outcome, num_nulls(timeline, history_text) FROM txanchor.history()')
[[ $history == 'HISTORY_UNKNOWN|2' ]] || fail "history() returned: $history"
observed=$(query txa36_v050 "SELECT outcome,
    system_identifier = (SELECT system_identifier::text FROM pg_control_system()),
    database_oid = (SELECT oid FROM pg_database WHERE datname = current_database()),
    backend_pid = pg_backend_pid(), in_recovery,
    num_nulls(completed_lsn, completed_timeline, started_lsn, started_timeline, history_timeline, history_text)
  FROM txanchor.validate(NULL)")
[[ $observed == 'UNSUPPORTED|t|t|t|f|6' ]] || fail "validate(NULL) returned: $observed"
token="TXA1:v2:exact:1:5:1:1000:0/1000000:0/1000100:0:00000000000000000000000000000000:txa36-check"
validated=$(query txa36_v050 "SELECT outcome FROM txanchor.validate('$token')")
[[ $validated == UNSUPPORTED ]] || fail "validate() of a token returned: $validated"
printf 'capabilities: %s\nhistory: %s\nvalidate(NULL): %s\nvalidate (token of another cluster): %s\n' \
  "$capabilities" "$history" "$observed" "$validated" >> "$UNQUALIFIED_ROOT/result.txt"

# With UNQUALIFIED_GDB_PREFIX set, for example to "sudo -n timeout -k 5s 60s", gdb reads the
# postmaster, from which every backend inherits the state of the preloaded library: no hook,
# no transaction callback, and the library's own record that the release is not qualified.
if [[ -n ${UNQUALIFIED_GDB_PREFIX+set} ]]; then
  postmaster=$(head -n 1 "$DATA/postmaster.pid")
  prints=()
  for symbol in post_parse_analyze_hook planner_hook ExecutorStart_hook ExecutorRun_hook ExecutorFinish_hook \
    ProcessUtility_hook object_access_hook needs_fmgr_hook fmgr_hook "'xact.c'::Xact_callbacks" \
    "'xact.c'::SubXact_callbacks" "'pg_txanchor.c'::server_qualified"; do
    prints+=(-ex "print $symbol")
  done
  # shellcheck disable=SC2086 # the prefix is a command with its arguments
  $UNQUALIFIED_GDB_PREFIX gdb -p "$postmaster" -batch -nx "${prints[@]}" > "$UNQUALIFIED_ROOT/hooks.gdb" 2>&1 ||
    fail "gdb could not read the postmaster"
  values=$(grep -E '^\$[0-9]+ = ' "$UNQUALIFIED_ROOT/hooks.gdb" || true)
  unset=$(grep -cE '^\$[0-9]+ = (\([A-Za-z_ *]+\) 0x0|false)$' <<< "$values" || true)
  ((unset == ${#prints[@]} / 2)) || fail "the postmaster holds a hook, a callback or capture state: ${values//$'\n'/; }"
  printf 'postmaster: %s of %s hooks, callback lists and server_qualified unset\n' "$unset" "$((${#prints[@]} / 2))" \
    >> "$UNQUALIFIED_ROOT/result.txt"
else
  printf 'postmaster: not read (UNQUALIFIED_GDB_PREFIX unset)\n' >> "$UNQUALIFIED_ROOT/result.txt"
fi

# A backend that loads the library late, without preload, refuses for the same reason and
# warns its client.
"$BIN/pg_ctl" -D "$DATA" -l "$LOG" -w -t 60 restart -o "-c shared_preload_libraries=''" > /dev/null ||
  fail "the server did not restart without preload"
[[ -z $(query postgres 'SHOW shared_preload_libraries') ]] || fail "the restarted server still preloads"
late=$(session txa36_v050 2> "$UNQUALIFIED_ROOT/late-load.err" <<'SQL'
BEGIN;
SELECT txanchor.arm('txa36-late');
COMMIT;
SQL
) || fail "the late-load session failed"
[[ $late == "$REFUSED" ]] || fail "a late load returned: $late"
grep -Fq "$WARNING" "$UNQUALIFIED_ROOT/late-load.err" || fail "a late load did not warn its client"
printf 'late load: %s\n' "$late" >> "$UNQUALIFIED_ROOT/result.txt"
# Here the negotiation statement of each session is the statement that loads the library.
check_client late-load

"$BIN/pg_ctl" -D "$DATA" -m fast -w stop > /dev/null
"$PYTHON" "$REPO_ROOT/lab/scan_server_logs.py" --known-issues "$REPO_ROOT/lab/known_server_log_issues.json" \
  --pg-ref "$PG_TAG" --label "unqualified server" "$UNQUALIFIED_ROOT/log" ||
  fail "the server log scan reported a finding"
printf 'PostgreSQL server_version_num %s started with pg_txanchor built for %s preloaded and refused capture\n' \
  "$unqualified" "$qualified" | tee -a "$UNQUALIFIED_ROOT/result.txt"
