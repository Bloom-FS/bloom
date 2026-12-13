#!/bin/bash
# Runs the gRPC oracles (tests/oracles, they speak bloomfs.v1 only) against a private PG + server started with scripts/bloom-pg.sh,
# one server configuration per group, and prints one RESULT line per oracle: name, exit code, last summary line.
#   tests/run-oracles.sh            all groups        tests/run-oracles.sh A  (only group A; groups: A plain, B locks, C blocks, D quota)
# Needs: server built (server/target/release), oracles built (cd tests/oracles && cargo build --release --locked), BLOOMD_PG_HOME / BLOOMD_PG_PORT / BLOOMD_PORT / BLOOMD_METRICS_PORT as for bloom-pg.sh.
# The chunk-e2e, batch-excl, dir-mtime, race-publish and ryw-commit oracles and the blocks-model phases write inline data, so they use volumes that are NOT block volumes (no blk- prefix).
# Every run uses FRESH volume names (suffix = time of day) and leaves its volumes in PG; the full output of each oracle is in $OUT (default ./oracle-out).
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$HERE/..; BLOOMPG=$ROOT/scripts/bloom-pg.sh
export BLOOMD_PG_HOME=${BLOOMD_PG_HOME:-$HOME/workspace/bloom-pg}; PORT=${BLOOMD_PORT:-38711}; MPORT=${BLOOMD_METRICS_PORT:-39711}
R=${ORACLE_BIN:-$HERE/oracles/target/release}; U=http://127.0.0.1:$PORT; T=$BLOOMD_PG_HOME/run/token; P=$(date +%H%M%S)
OUT=${OUT:-$PWD/oracle-out}; mkdir -p "$OUT"; WANT=${1:-ABCD}; TMO=${ORACLE_TIMEOUT:-290}
# the plain server (bloom-pg.sh would otherwise turn on its ready-to-mount defaults); each group then sets what it needs
restart() { "$BLOOMPG" stop >/dev/null; env BLOOMD_CHUNK_STORE=off BLOOMD_BLOCK_VOLUMES= BLOOMD_TAGS=0 BLOOMD_BRANCH_GC=0 BLOOMD_XATTR=0 BLOOMD_QUIET=1 "$@" "$BLOOMPG" start >/dev/null || { echo "cannot start the server" >&2; exit 1; }; }
run() { name=$1; shift; ( "$@" ) > "$OUT/$name.out" 2>&1; rc=$?
  echo "RESULT $name exit=$rc :: $(grep -E 'finding|failure|FAIL|problem|PASS|violation|ok:|OK|all checks|WRONG SIZE|equal=' "$OUT/$name.out" | tail -2 | tr '\n' ' ' | cut -c1-200)"; }
if [[ $WANT == *A* ]]; then restart BLOOMD_XATTR=1 BLOOMD_TAGS=1
  run fs-semantics   env VOL=s$P ENTRIES=2000 timeout $TMO "$R/bloom-fs-semantics" $U $T
  run batch-model    env VOL=bm$P timeout $TMO "$R/bloom-batch-model" $U $T
  run branch-model   env VOL=br$P timeout $TMO "$R/bloom-branch-model" $U $T
  run rename2-model  env VOL=r2$P STEPS=150 RUNS=2 timeout $TMO "$R/bloom-rename2-model" $U $T
  run link-model     env VOL=lk$P OPS=3000 TRIALS=40 timeout $TMO "$R/bloom-link-model" $U $T
  run git-model      env VOL=gt$P ROUNDS=12 timeout $TMO "$R/bloom-git-model" $U $T
  run linemerge      env VOL=lm$P N=20 timeout $TMO "$R/bloom-linemerge-model" $U $T
  run xattr-model    env VOL=xo$P timeout $TMO "$R/bloom-xattr-model" $U $T
  run ryw-model      env VOL=rw$P ITERS=1500 timeout $TMO "$R/bloom-ryw-model" $U $T
  run cancel-model   env VOL=cn$P ITERS=1500 timeout $TMO "$R/bloom-cancel-model" $U $T
  run fsx-model      env VOL=fx$P OPS=20000 timeout $TMO "$R/bloom-fsx-model" $U $T
  run append-model   env VOL=ap$P RECORDS=300 METRICS=127.0.0.1:$MPORT timeout $TMO "$R/bloom-append-model" $U $T
fi
if [[ $WANT == *B* ]]; then restart BLOOMD_LOCK_LEASE_S=3
  run lock-model     env VOL=lo$P TTL=3 OPS=1500 timeout $TMO "$R/bloom-lock-model" $U $T
fi
if [[ $WANT == *C* ]]; then CS=$((PORT+8)); restart BLOOMD_BLOCK_VOLUMES=blk- BLOOMD_CHUNK_STORE=mem BLOOMD_CHUNK_PUBLIC_URL=http://127.0.0.1:$CS BLOOMD_CHUNK_STANDIN_LISTEN=127.0.0.1:$CS
  run blocks-contract env VOL=bc$P PHASE=contract timeout $TMO "$R/bloom-blocks-model" $U $T
  run blocks-branch   env VOL=bb$P PHASE=branch timeout $TMO "$R/bloom-blocks-model" $U $T
  for s in "block-e2e 40" "block-stale" "block-short" "block-enoent" "block-churn 60 1" "block-soak 100 30" "chunk-e2e 32" "race-publish 30" "batch-excl" "ryw-commit 200 4 4" "dir-mtime"; do
    set -- $s; c=$1; shift; v=blk-$c$P; case $c in chunk-e2e|batch-excl|dir-mtime|race-publish|ryw-commit) v=plain-$c$P;; esac
    run amp-$c env VOL=$v timeout $TMO "$R/bloom-amp" $U $T $c "$@"
  done
fi
if [[ $WANT == *D* ]]; then restart BLOOMD_VOLUME_QUOTA_BYTES=4194304 BLOOMD_ORPHAN_TTL_S=600 BLOOMD_QUOTA_RECLAIM_GRACE_S=10 BLOOMD_XATTR=1
  run quota-test     env VOL=q$P METRICS=127.0.0.1:$MPORT timeout $TMO "$R/bloom-quota-test" $U $T
  run quota-test-xattr env VOL=qx$P XQ=1 METRICS=127.0.0.1:$MPORT timeout $TMO "$R/bloom-quota-test" $U $T
fi
"$BLOOMPG" stop >/dev/null; echo ALL_DONE
