#!/usr/bin/env bash
set -euo pipefail

LAB_ROOT=${LAB_ROOT:-"$HOME/.local/pg_txanchor/lab"}
PG_CONFIG=${PG_CONFIG:-"$HOME/.local/pg_txanchor/pg/REL_19_0/bin/pg_config"}
BIN=$("$PG_CONFIG" --bindir)
for node in standby primary; do
  data="$LAB_ROOT/$node"
  if [[ -f "$data/PG_VERSION" ]] && "$BIN/pg_ctl" -D "$data" status >/dev/null 2>&1; then
    "$BIN/pg_ctl" -D "$data" stop -m fast -w
  fi
done
