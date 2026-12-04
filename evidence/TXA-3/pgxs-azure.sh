#!/usr/bin/env bash
set -euo pipefail
root=$1
export PG_CONFIG="$root/pg19/bin/pg_config"
BIN=$("$PG_CONFIG" --bindir)
port=56401
test -z "$(ss -ltn | awk -v suffix=":$port" '$4 ~ suffix"$"')"
dir="$root/pgxs-baseline"
mkdir "$dir"
cd "$root/frozen2/source"
"$BIN/initdb" -D "$dir/data" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=trust > "$dir/initdb.log"
cat >> "$dir/data/postgresql.auto.conf" <<CONF
listen_addresses = '127.0.0.1'
unix_socket_directories = ''
port = $port
max_prepared_transactions = 5
wal_level = 'replica'
fsync = on
synchronous_commit = on
CONF
"$BIN/pg_ctl" -D "$dir/data" -l "$dir/server.log" -w start
stop() {
    "$BIN/pg_ctl" -D "$dir/data" -m fast -w stop | tee "$dir/stop.log"
}
trap stop EXIT
PGHOST=127.0.0.1 PGPORT="$port" make installcheck PG_CONFIG="$PG_CONFIG" |& tee "$dir/installcheck.log"
