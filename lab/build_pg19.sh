#!/usr/bin/env bash
set -euo pipefail

PG_TAG=${PG_TAG:-REL_19_0}
PG_SOURCE_COMMIT=${PG_SOURCE_COMMIT:-5c839a2a08b9b87a349be97371fac6c5a2873b10}
LAB_ROOT=${LAB_ROOT:-"$HOME/.local/pg_txanchor"}
SRC_DIR=${SRC_DIR:-"$LAB_ROOT/src/postgresql-$PG_TAG"}
PREFIX=${PREFIX:-"$LAB_ROOT/pg/$PG_TAG"}
BUILD_DIR=${BUILD_DIR:-"$LAB_ROOT/build/postgresql-$PG_TAG"}
JOBS=${JOBS:-$(getconf _NPROCESSORS_ONLN)}

mkdir -p "$(dirname "$SRC_DIR")" "$BUILD_DIR" "$PREFIX"
if [[ ! -d "$SRC_DIR/.git" ]]; then
  git clone --depth 1 --branch "$PG_TAG" https://github.com/postgres/postgres.git "$SRC_DIR"
fi
git -C "$SRC_DIR" fetch --depth 1 origin "refs/tags/$PG_TAG:refs/tags/$PG_TAG"
git -C "$SRC_DIR" checkout --detach "$PG_TAG"
test "$(git -C "$SRC_DIR" rev-parse HEAD)" = "$PG_SOURCE_COMMIT"

cd "$BUILD_DIR"
"$SRC_DIR/configure" \
  --prefix="$PREFIX" \
  --enable-debug \
  --enable-cassert \
  --enable-tap-tests \
  --with-openssl
make -j"$JOBS" world-bin
make install-world-bin

{
  printf 'tag=%s\n' "$PG_TAG"
  printf 'commit=%s\n' "$(git -C "$SRC_DIR" rev-parse HEAD)"
  printf 'configure='
  "$PREFIX/bin/pg_config" --configure
  "$PREFIX/bin/postgres" --version
  "$PREFIX/bin/pg_config" --version
} | tee "$LAB_ROOT/pg19-build-identity.txt"
