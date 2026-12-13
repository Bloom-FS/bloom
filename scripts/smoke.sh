#!/bin/bash
# Smoke test (about a minute): starts PostgreSQL + the server with scripts/bloom-pg.sh in $BLOOMD_PG_HOME, runs the POSIX-semantics oracle and a branch / commit / merge round
# trip through bloom, then stops everything. Exit 0 = all good.
set -u
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$HERE/..
export BLOOMD_PG_HOME=${BLOOMD_PG_HOME:-$(mktemp -d "${TMPDIR:-/tmp}/bloom-pg-smoke.XXXXXX")}
PORT=${BLOOMD_PORT:-38711}; U=http://127.0.0.1:$PORT; T=$BLOOMD_PG_HOME/run/token
O=${ORACLE_BIN:-$ROOT/tests/oracles/target/release}; CTL=${BLOOMD_CTL:-$ROOT/client/target/release/bloom}
fail=0; step() { echo "== $*"; }
trap '"$HERE/bloom-pg.sh" stop >/dev/null 2>&1' EXIT
for b in "$O/bloom-fs-semantics" "$CTL" "$ROOT/server/target/release/bloom-server"; do [ -x "$b" ] || [ -n "${BLOOMD_SERVER_BIN:-}" ] || { echo "missing $b (build first, docs/OPERATIONS.md)"; exit 2; }; done
step start; BLOOMD_CHUNK_STORE=off BLOOMD_BLOCK_VOLUMES= BLOOMD_BRANCH_GC=0 BLOOMD_QUIET=1 BLOOMD_XATTR=1 BLOOMD_TAGS=1 "$HERE/bloom-pg.sh" start || exit 1
step "POSIX semantics oracle"; VOL=smoke ENTRIES=500 "$O/bloom-fs-semantics" $U "$T" > "$BLOOMD_PG_HOME/run/smoke-semantics.out" 2>&1; tail -1 "$BLOOMD_PG_HOME/run/smoke-semantics.out"
grep -q ' 0 FAIL' "$BLOOMD_PG_HOME/run/smoke-semantics.out" || { echo "FAIL: fs-semantics"; fail=1; }
step "branch / commit / merge via bloom"
c() { "$CTL" $U - "$T" smoke-ctl "$@"; }
c commit main "init" >/dev/null && c branch main exp >/dev/null && c commit exp "work" >/dev/null && c merge exp main || { echo "FAIL: bloom"; fail=1; }
c list | grep -q '^main ' || { echo "FAIL: list"; fail=1; }
step "volumes in the catalog"; "$HERE/bloom-pg.sh" psql -Atc "select id, generation from bloom_meta.volumes order by id"
[ $fail = 0 ] && echo "SMOKE OK" || echo "SMOKE FAILED"; exit $fail
