#!/usr/bin/env bash
# bench.sh: end-to-end benchmark of Bloom (FUSE mount, bloom-server, PostgreSQL, object store) against the local disk.
#
# Usage: scripts/bench.sh [--store s3|dir|both] [--runs N] [--workloads LIST] [--cold] [--no-local] [--dir DIR]
#   --store s3|dir|both  the server's object store (default both). s3: RustFS in Docker, reached through presigned URLs
#                        (the production path). dir: the server's local-directory store and its stand-in HTTP listener
#   --runs N             runs of every workload (default 3); each run uses a fresh volume or a fresh local directory
#   --workloads LIST     comma list (default 1,2,3,4,5): 1 archive extraction (Linux kernel tar), 2 parallel build
#                        (cargo build -j4 of client/), 3 metadata (10,000 empty files: create, stat, rename, delete),
#                        4 throughput (1 GiB file: write, read after a remount), 5 Bloom operations on the extracted tree
#                        (commit, branch, mount, diff, merge; runs inside workload 1, which it needs)
#   --cold               also measure the reads of workloads 1, 3 and 4 cold, on both sides: the walk and the read-back
#                        of the tree, the stat of the 10,000 files, the read of the 1 GiB file (metrics *_cold_*).
#                        Before every cold read, Bloom: `bloom flush`, `bloom umount`, restart bloom-server, PostgreSQL
#                        and (S3) RustFS and wait until they answer; both sides: sync and drop the kernel caches;
#                        Bloom: mount again. Dropping the caches needs exactly this command to work without a password:
#                          echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null
#                        for example with the sudoers rule `USER ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches`.
#                        --cold stops at once, before anything else, when that command is refused.
#   --no-local           skip the local-disk baseline
#   --dir DIR            work directory (default ${TMPDIR:-/tmp}/bloom-bench). Inputs are cached in DIR/cache; every
#                        invocation writes DIR/results-<UTC time>/; mounts, local copies and the server live in DIR too
#
# What it does: downloads linux-$BENCH_KERNEL_VERSION.tar.xz once (sha256 checked) and decompresses it to a plain .tar,
# makes a 1 GiB random file and a copy of client/ (symlinks resolved, no target/), runs the local baseline, then for
# each store starts PostgreSQL (and RustFS) in Docker and bloom-server on loopback, runs the workloads, deletes each
# volume after its run, and stops everything it started. A Bloom timing that writes includes `bloom flush` (when it
# returns, the data is stored on the server); a local timing that writes includes `sync`. Reads: a "fresh mount" read
# follows `bloom umount` + a new mount (the client's caches are empty; the server side and the page cache are warm); a
# warm read (*_warm_*) repeats a read on the same mount or directory, on both sides; a cold read (*_cold_*, --cold)
# follows the cold step above. Without --cold, no cache is dropped.
#
# Output in DIR/results-<time>/: results.tsv (store, workload, run, metric, value, unit, note; one line per
# measurement or check), summary.tsv and summary.txt (median, min, max per metric and the ratio to local),
# versions.txt, bench.log, logs/ (output of every step, the server, the mounts, the containers).
#
# Prerequisites: Linux with FUSE (/dev/fuse, fusermount3 or fusermount; no root needed), Docker, curl, xz, perl, GNU
# tar and coreutils, the release binaries (server/target/release/bloom-server and client/target/release/bloom, or
# BENCH_SERVER_BIN and BENCH_BLOOM_BIN), and for workload 2 the toolchain of client/rust-toolchain.toml with the
# client's dependencies already in ~/.cargo (the build runs --offline: `cd client && cargo fetch --locked` once).
# About 25 GB free in DIR. Duration: about 1 h for the default (3 runs, both stores; 57 min on a 16-thread desktop),
# half of it reading the extracted tree back (BENCH_VERIFY_CONTENT=first shortens it); --cold reads the tree back two
# more times per run.
#
# Ports, 127.0.0.1 only, checked free at start: BENCH_GRPC_PORT 38930, BENCH_METRICS_PORT 38931, BENCH_OBJECTS_PORT
# 38932 (dir store), BENCH_PG_PORT 45440, BENCH_S3_PORT 39900, BENCH_S3_CONSOLE_PORT 39901 (RustFS console, disabled).
# Containers (host network, listening on 127.0.0.1 only): bloom-bench-pg, bloom-bench-rustfs and short-lived
# bloom-bench-awscli-N (it refuses to start if one exists; all are removed at exit). Other knobs:
# BENCH_KERNEL_VERSION / BENCH_KERNEL_SHA256, BENCH_PG_IMAGE, BENCH_RUSTFS_IMAGE, BENCH_AWSCLI_IMAGE,
# BENCH_STEP_TIMEOUT (seconds per timed step, default 3600), BENCH_JOBS (cargo -j, default 4), BENCH_FILES (workload 3,
# default 10000), BENCH_VERIFY_CONTENT (runs whose extracted tree is read back and compared with the archive by
# `tar --compare`, also timed: "all" (default), "first" or "none").
set -u
set -o pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
STORES=both RUNS=3 WORKLOADS=1,2,3,4,5 LOCAL=1 COLD=0 WORK=${TMPDIR:-/tmp}/bloom-bench

usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; exit "${1:-2}"; }
need_arg() { [ "$1" -ge 2 ] || { echo "bench.sh: $2 needs a value" >&2; usage 64; }; }
while [ $# -gt 0 ]; do
  case $1 in
    --store) need_arg $# "$1"; STORES=$2; shift 2 ;;
    --runs) need_arg $# "$1"; RUNS=$2; shift 2 ;;
    --workloads) need_arg $# "$1"; WORKLOADS=$2; shift 2 ;;
    --cold) COLD=1; shift ;;
    --no-local) LOCAL=0; shift ;;
    --dir) need_arg $# "$1"; WORK=$2; shift 2 ;;
    -h | --help) usage 0 ;;
    *) echo "bench.sh: unknown argument '$1'" >&2; usage 64 ;;
  esac
done
case $STORES in s3) STORE_LIST=(s3) ;; dir) STORE_LIST=(dir) ;; both) STORE_LIST=(s3 dir) ;; *) echo "bench.sh: --store s3|dir|both" >&2; exit 64 ;; esac
[[ $RUNS =~ ^[1-9][0-9]*$ ]] || { echo "bench.sh: --runs takes a positive number" >&2; exit 64; }
[[ $WORKLOADS =~ ^[1-5](,[1-5])*$ ]] || { echo "bench.sh: --workloads takes a comma list of 1 to 5" >&2; exit 64; }
has_w() { case ",$WORKLOADS," in *",$1,"*) return 0 ;; esac; return 1; }
has_s3() { case " ${STORE_LIST[*]} " in *" s3 "*) return 0 ;; esac; return 1; }
has_w 5 && ! has_w 1 && WORKLOADS=1,$WORKLOADS

# --- settings ---------------------------------------------------------------------------------------------------
BLOOM=${BENCH_BLOOM_BIN:-$REPO/client/target/release/bloom}
SERVER=${BENCH_SERVER_BIN:-$REPO/server/target/release/bloom-server}
GRPC_PORT=${BENCH_GRPC_PORT:-38930} METRICS_PORT=${BENCH_METRICS_PORT:-38931} OBJ_PORT=${BENCH_OBJECTS_PORT:-38932}
PG_PORT=${BENCH_PG_PORT:-45440} S3_PORT=${BENCH_S3_PORT:-39900} S3_CONSOLE_PORT=${BENCH_S3_CONSOLE_PORT:-39901}
KVER=${BENCH_KERNEL_VERSION:-6.12.121}
if [ -n "${BENCH_KERNEL_VERSION:-}" ]; then KSHA=${BENCH_KERNEL_SHA256:-}; else KSHA=${BENCH_KERNEL_SHA256:-7b2d2012e6ec4014dd5c4762100e110bc48ee03852ca687afde8a21e85d62608}; fi
# images pinned by digest: the ones the published figures were measured with
PG_IMAGE=${BENCH_PG_IMAGE:-postgres@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328}
RUSTFS_IMAGE=${BENCH_RUSTFS_IMAGE:-rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c}
AWSCLI_IMAGE=${BENCH_AWSCLI_IMAGE:-amazon/aws-cli@sha256:7c55c4b0a46756763006bc78766dcbcbb30f1642f26a5ec73b31af255bff12bd}
STEP_TIMEOUT=${BENCH_STEP_TIMEOUT:-3600} JOBS=${BENCH_JOBS:-4} NFILES=${BENCH_FILES:-10000}
VERIFY_CONTENT=${BENCH_VERIFY_CONTENT:-all}
PG_NAME=bloom-bench-pg RUSTFS_NAME=bloom-bench-rustfs BUCKET=bloom-bench
QUOTA=1099511627776 # 1 TiB: the default quota of new volumes (2 GiB) is too small for the 1 GiB file and the build
rand_hex() { head -c "$1" /dev/urandom | od -An -tx1 | tr -d ' \n'; }
PG_PASS=$(rand_hex 12) S3_KEY=bench$(rand_hex 6) S3_SECRET=$(rand_hex 16)

# only the settings above apply: no BLOOM_* / BLOOMD_* variable of the caller reaches the server or the mounts
while IFS= read -r v; do unset "$v"; done < <(compgen -e | grep -E '^BLOOMD?_')
export BLOOM_UMOUNT_WAIT_S=600 # how long `bloom umount` waits for the mount process to end (default 60); not a speed knob

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT=$WORK/results-$STAMP LOGS=$WORK/results-$STAMP/logs CACHE=$WORK/cache MNT=$WORK/mnt LOCALDIR=$WORK/local SRVDIR=$WORK/server
TSV=$OUT/results.tsv LOG=$OUT/bench.log
KTAR=$CACHE/linux-$KVER.tar SRC_TAR=$CACHE/client-src.tar RAND=$CACHE/random-1GiB.bin
mkdir -p "$OUT" "$LOGS" "$CACHE" "$MNT" "$LOCALDIR" "$SRVDIR" || exit 1
printf 'store\tworkload\trun\tmetric\tvalue\tunit\tnote\n' > "$TSV"

# --- helpers ----------------------------------------------------------------------------------------------------
log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$LOG" >&2; }
die() { log "FATAL: $*"; exit 1; }
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.3f", b - a }'; }
sub_t() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.3f", b - a }'; }
rate() { awk -v n="$1" -v t="$2" 'BEGIN { if (t > 0) printf "%.1f", n / t; else print "nan" }'; }
# record STORE WORKLOAD RUN METRIC VALUE UNIT [NOTE]
record() {
  local note=${7:-}; note=${note//$'\t'/ }; note=${note//$'\n'/ | }
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" "$6" "$note" >> "$TSV"
  log "  $1 $2 r$3 $4 = $5 $6${note:+ ($note)}"
}
# check STORE WORKLOAD RUN NAME OK? NOTE: a correctness check (unit "check", value ok or FAIL)
check() { if [ "$5" = 0 ]; then record "$1" "$2" "$3" "$4" ok check "$6"; else record "$1" "$2" "$3" "$4" FAIL check "$6"; fi; }
# tcmd OUTFILE CMD...: run CMD, output appended to OUTFILE; sets RC and EL (elapsed seconds)
RC=0 EL=0
tcmd() { local out=$1 t0; shift; t0=$(now); "$@" >> "$out" 2>&1; RC=$?; EL=$(since "$t0"); }
port_busy() { (echo > "/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
container_exists() { docker container inspect "$1" > /dev/null 2>&1; }

# --- what this script started, for the cleanup ----------------------------------------------------------------
CONTAINERS=() MOUNTS=() SERVER_PID=""
forget_mount() { local m keep=(); for m in ${MOUNTS[@]+"${MOUNTS[@]}"}; do [ "$m" = "$1" ] || keep+=("$m"); done; MOUNTS=(${keep[@]+"${keep[@]}"}); }
# bmount VOLUME DIR [ARGS]: a background mount; its messages go to logs/<store>-mount.log
bmount() {
  local vol=$1 dir=$2; shift 2
  mkdir -p "$dir" || return 1
  BLOOM_VERBOSE=1 "$BLOOM" "$vol" mount "$dir" "$@" >> "$LOGS/$CUR_STORE-mount.log" 2>&1 < /dev/null || { log "mount of $vol on $dir failed (see $LOGS/$CUR_STORE-mount.log)"; return 1; }
  MOUNTS+=("$dir")
}
bumount() {
  local rc; "$BLOOM" umount "$1" >> "$LOGS/$CUR_STORE-mount.log" 2>&1; rc=$?
  [ $rc = 0 ] || log "bloom umount $1 exited $rc"
  mountpoint -q "$1" || forget_mount "$1"
  return $rc
}
stop_server() {
  [ -n "$SERVER_PID" ] || return 0
  kill "$SERVER_PID" 2> /dev/null
  for _ in $(seq 1 60); do kill -0 "$SERVER_PID" 2> /dev/null || break; sleep 0.5; done
  kill -0 "$SERVER_PID" 2> /dev/null && { log "server $SERVER_PID still running after 30 s: SIGKILL"; kill -9 "$SERVER_PID"; }
  wait "$SERVER_PID" 2> /dev/null
  SERVER_PID=""
}
stop_containers() {
  local c
  for c in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
    docker logs "$c" > "$LOGS/container-$c-${CUR_STORE:-none}.log" 2>&1
    docker stop -t 30 "$c" > /dev/null 2>&1 || log "docker stop $c failed"
  done
  CONTAINERS=()
}
cleanup() {
  local m
  for m in ${MOUNTS[@]+"${MOUNTS[@]}"}; do
    log "cleanup: unmounting $m"
    timeout 300 "$BLOOM" umount "$m" >> "$LOGS/cleanup.log" 2>&1 || timeout 120 "$BLOOM" umount --lazy "$m" >> "$LOGS/cleanup.log" 2>&1 \
      || fusermount3 -u -z "$m" >> "$LOGS/cleanup.log" 2>&1 || fusermount -u -z "$m" >> "$LOGS/cleanup.log" 2>&1
  done
  MOUNTS=()
  [ -n "$SERVER_PID" ] && { log "cleanup: stopping the server (pid $SERVER_PID)"; stop_server; }
  [ ${#CONTAINERS[@]} -gt 0 ] && { log "cleanup: stopping ${CONTAINERS[*]}"; stop_containers; }
}
trap cleanup EXIT
trap 'log "interrupted"; exit 130' INT TERM

# --- preflight --------------------------------------------------------------------------------------------------
CUR_STORE=none
preflight() {
  local t p c
  for t in "$BLOOM" "$SERVER"; do [ -x "$t" ] || die "missing binary $t (build it, or set BENCH_BLOOM_BIN / BENCH_SERVER_BIN)"; done
  for t in curl xz perl tar dd cmp find timeout mountpoint sha256sum; do command -v "$t" > /dev/null || die "missing command $t"; done
  [ -e /dev/fuse ] || die "no /dev/fuse"
  command -v fusermount3 > /dev/null || command -v fusermount > /dev/null || die "no fusermount3 / fusermount"
  if [ ${#STORE_LIST[@]} -gt 0 ]; then
    docker info > /dev/null 2>&1 || die "docker does not answer"
    for p in "$GRPC_PORT" "$METRICS_PORT" "$OBJ_PORT" "$PG_PORT" "$S3_PORT" "$S3_CONSOLE_PORT"; do port_busy "$p" && die "port 127.0.0.1:$p is in use (set BENCH_*_PORT)"; done
    for c in "$PG_NAME" "$RUSTFS_NAME"; do container_exists "$c" && die "a container named $c exists already; it is not ours to remove"; done
  fi
  has_w 2 && { command -v cargo > /dev/null || die "workload 2 needs cargo"; }
  if [ "$COLD" = 1 ]; then
    drop_caches 2> /dev/null || die "--cold needs to drop the kernel caches without a password, and this was refused: echo 3 | sudo -n tee /proc/sys/vm/drop_caches. Allow exactly that, for example with the sudoers rule '$(id -un) ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches', or run without --cold"
  fi
  local free_kb; free_kb=$(df -Pk "$WORK" | awk 'NR == 2 { print $4 }')
  [ "${free_kb:-0}" -gt 25000000 ] || die "less than 25 GB free in $WORK"
}

prepare_inputs() {
  local xzf=$CACHE/linux-$KVER.tar.xz
  if [ ! -s "$KTAR" ]; then
    if [ ! -s "$xzf" ]; then
      log "downloading linux-$KVER.tar.xz"
      curl -sSf -o "$xzf.part" "https://cdn.kernel.org/pub/linux/kernel/v${KVER%%.*}.x/linux-$KVER.tar.xz" || die "download failed"
      mv "$xzf.part" "$xzf" || die "cannot write $xzf"
    fi
    if [ -z "$KSHA" ]; then
      KSHA=$(curl -sSf "https://cdn.kernel.org/pub/linux/kernel/v${KVER%%.*}.x/sha256sums.asc" | awk -v f="linux-$KVER.tar.xz" '$2 == f { print $1 }')
      [ -n "$KSHA" ] || die "no sha256 for linux-$KVER.tar.xz on kernel.org; set BENCH_KERNEL_SHA256"
    fi
    echo "$KSHA  $xzf" | sha256sum -c --quiet - || die "sha256 of $xzf does not match"
    log "decompressing to $KTAR (once; xz is not part of any timing)"
    xz -dc "$xzf" > "$KTAR.part" || die "xz failed"
    mv "$KTAR.part" "$KTAR" || die "cannot write $KTAR"
  fi
  if [ "$(stat -c %s "$RAND" 2> /dev/null)" != 1073741824 ]; then
    log "writing a 1 GiB random file"
    head -c 1073741824 /dev/urandom > "$RAND.part" || die "cannot write $RAND.part"
    mv "$RAND.part" "$RAND" || die "cannot write $RAND"
  fi
  # client/ with symlinks resolved (grpc-fs/proto/bloom_fs.proto points outside client/), without build output
  tar -C "$REPO" -chf "$SRC_TAR" --exclude=client/target --exclude='*/target' client || die "cannot pack client/"
  # expected content of the extracted tree, from the archive listing: regular files, dirs (+1: the extraction root), symlinks, bytes
  tar -tvf "$KTAR" | awk '{ t = substr($1, 1, 1); n[t]++; if (t == "-") s += $3 }
    END { printf "%d %d %d %.0f\n", n["-"] + n["h"], n["d"] + 1, n["l"], s }' > "$CACHE/linux-$KVER.expected" || die "cannot list $KTAR"
  read -r EXP_FILES EXP_DIRS EXP_LINKS EXP_BYTES < "$CACHE/linux-$KVER.expected"
  # files changed by workload 5: the first 100 regular files under kernel/ (branch exp), the next 100 (branch b2), one
  # file under Documentation/ (changed on main before the three-way merge)
  tar -tvf "$KTAR" | awk -v k="linux-$KVER/kernel/" 'substr($1, 1, 1) == "-" && index($6, k) == 1 { print $6 }' | LC_ALL=C sort > "$CACHE/kernel-files.txt"
  head -n 100 "$CACHE/kernel-files.txt" > "$CACHE/mod-a.txt"
  sed -n '101,200p' "$CACHE/kernel-files.txt" > "$CACHE/mod-b.txt"
  tar -tvf "$KTAR" | awk -v k="linux-$KVER/Documentation/" 'substr($1, 1, 1) == "-" && index($6, k) == 1 { print $6 }' | LC_ALL=C sort | head -n 1 > "$CACHE/mod-main.txt"
  [ "$(wc -l < "$CACHE/mod-b.txt")" = 100 ] && [ -s "$CACHE/mod-main.txt" ] || die "cannot pick the files workload 5 changes"
  log "inputs: $KTAR ($EXP_FILES files, $((EXP_DIRS - 1)) dirs, $EXP_LINKS symlinks, $EXP_BYTES bytes), $RAND, $SRC_TAR"
}

versions() {
  {
    echo "date_utc        $(date -u +%FT%TZ)"
    echo "git             $(git -C "$REPO" rev-parse --short HEAD 2> /dev/null); not committed: $(git -C "$REPO" status --porcelain 2> /dev/null | tr '\n' ' ')"
    echo "bloom_version   $(awk -F'"' '/^version/ { print $2; exit }' "$REPO/client/Cargo.toml")"
    echo "bloom_bin       $BLOOM sha256=$(sha256sum "$BLOOM" | cut -c1-16)"
    echo "server_bin      $SERVER sha256=$(sha256sum "$SERVER" | cut -c1-16)"
    echo "rustc_client    $(cd "$REPO/client" && rustc --version 2> /dev/null)"
    echo "kernel          $(uname -r)"
    # shellcheck source=/dev/null
    echo "os              $(. /etc/os-release 2> /dev/null && echo "$PRETTY_NAME")"
    echo "cpu             $(awk -F': ' '/^model name/ { print $2; exit }' /proc/cpuinfo), $(nproc) threads"
    echo "memory          $(awk '/^MemTotal/ { printf "%.1f GiB", $2 / 1048576 }' /proc/meminfo)"
    echo "work_dir_fs     $(df -PT "$WORK" | awk 'NR == 2 { print $2, $1 }')"
    echo "load_at_start   $(cut -d' ' -f1-3 /proc/loadavg)"
    echo "kernel_tar      linux-$KVER.tar ($EXP_FILES files, $((EXP_DIRS - 1)) dirs, $EXP_LINKS symlinks, $EXP_BYTES bytes)"
    if [ ${#STORE_LIST[@]} -gt 0 ]; then
      echo "docker          $(docker version --format '{{.Server.Version}}' 2> /dev/null)"
      echo "pg_image        $PG_IMAGE"
      has_s3 && echo "rustfs_image    $RUSTFS_IMAGE ($(docker run --rm --name bloom-bench-rustfs-version --entrypoint /usr/bin/rustfs "$RUSTFS_IMAGE" --version 2> /dev/null | head -n 1))"
    fi
    echo "cargo_jobs      $JOBS"
    echo "verify_content  $VERIFY_CONTENT"
    echo "cold            $([ "$COLD" = 1 ] && echo 'on (--cold)' || echo off)"
  } >> "$OUT/versions.txt"
}

# --- local disk or Bloom: the same steps ------------------------------------------------------------------------
# a run works in DIR_OF(store, name): a local directory, or the mount of volume NAME
dir_of() { if [ "$1" = local ]; then echo "$LOCALDIR/$2"; else echo "$MNT/$1/$2"; fi; }
open_target() { # STORE NAME DIR: create the local directory, or mount a fresh volume
  if [ "$1" = local ]; then rm -rf "$3" && mkdir -p "$3"; else bmount "$2" "$3"; fi
}
durable() { # STORE DIR: local: sync; Bloom: bloom flush (returns when everything the mount buffers is stored)
  if [ "$1" = local ]; then sync; else "$BLOOM" flush "$2" >> "$LOGS/$1-flush.log" 2>&1; fi
}
remount() { # STORE NAME DIR [WORKLOAD RUN]: Bloom: unmount then mount again, so the client caches are cold
  [ "$1" = local ] && return 0
  local t0 rc; t0=$(now)
  bumount "$3"; rc=$?
  [ -n "${4:-}" ] && record "$1" "$4" "$5" umount_s "$(since "$t0")" s "bloom umount, after the flush"
  bmount "$2" "$3" || return 1
  return $rc
}
close_target() { # STORE NAME DIR: delete the local copy, or unmount and delete the volume
  if [ "$1" = local ]; then rm -rf "$3"; return 0; fi
  mountpoint -q "$3" && bumount "$3"
  "$BLOOM" "$2" delete-volume --yes >> "$LOGS/$1-volumes.log" 2>&1 || log "delete-volume $2 failed (see $LOGS/$1-volumes.log)"
}
# the only privileged command of the script (--cold): write back dirty pages, then drop the page cache, dentries, inodes
drop_caches() { sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches > /dev/null; }
cold_step() { # STORE NAME DIR WORKLOAD RUN LABEL: make the next read cold (--cold); Bloom: DIR is mounted again after it
  local s=$1 name=$2 dir=$3 w=$4 r=$5 what t0 rc=0
  t0=$(now)
  if [ "$s" = local ]; then
    what="sync, drop the kernel caches"
  else
    what="bloom flush, bloom umount, restart bloom-server and PostgreSQL$([ "$s" = s3 ] && echo ' and RustFS'), sync, drop the kernel caches, mount"
    "$BLOOM" flush "$dir" >> "$LOGS/$s-flush.log" 2>&1 || rc=1
    bumount "$dir" || rc=1
    restart_backends "$s" "$name" || rc=1
  fi
  drop_caches || rc=1
  if [ "$s" != local ]; then bmount "$name" "$dir" || rc=1; fi
  check "$s" "$w" "$r" "cold_before_$6" $rc "$what ($(since "$t0") s)"
  return $rc
}
walk_tree() { # STORE RUN DIR METRIC NOTE: find over the extracted tree, timed and checked against the archive
  local t0 got ok sfx; t0=$(now); got=$(walk "$3")
  record "$1" w1 "$2" "$4" "$(since "$t0")" s "$5"
  sfx=${4#walk}; sfx=${sfx%_s}
  [ "$got" = "$EXP_FILES $EXP_DIRS $EXP_LINKS $EXP_BYTES" ]; ok=$?
  check "$1" w1 "$2" "tree_complete$sfx" $ok "found files/dirs/symlinks/bytes: $got; expected $EXP_FILES $EXP_DIRS $EXP_LINKS $EXP_BYTES"
}
compare_tree() { # STORE RUN DIR METRIC OUTFILE NOTE: tar --compare (reads every file back), timed and checked
  local t0 t1 vrc ok sfx
  t0=$(now); timeout "$STEP_TIMEOUT" tar -df "$KTAR" -C "$3" > "$5" 2>&1; t1=$(now)
  # owner and mode differ from the archive for every entry (not root, umask): not counted
  vrc=$(grep -cvE ': (Uid|Gid|Mode) differs$' "$5")
  record "$1" w1 "$2" "$4" "$(sub_t "$t0" "$t1")" s "$6"
  sfx=${4#compare}; sfx=${sfx%_s}
  [ "$vrc" = 0 ]; ok=$?; check "$1" w1 "$2" "content_equal$sfx" $ok "$vrc difference(s) in content, size, mtime or symlink target (see $5)"
}
stat_files() { # STORE RUN DIR PREFIX NOTE: find -printf %s over the files of workload 3 (one stat each), timed and checked
  local t0 el n ok; t0=$(now); n=$(find "$3" -type f -printf '%s\n' | wc -l); el=$(since "$t0")
  record "$1" w3 "$2" "${4}_s" "$el" s "$5"
  record "$1" w3 "$2" "${4}_ops" "$(rate "$NFILES" "$el")" ops/s "$4"
  [ "$n" = "$NFILES" ]; ok=$?; check "$1" w3 "$2" "${4}_count" $ok "$n files seen"
}
read_big() { # STORE RUN FILE PREFIX NOTE LOG: dd of the 1 GiB file to /dev/null, timed
  local t0 t1 rc; t0=$(now); timeout "$STEP_TIMEOUT" dd if="$3" of=/dev/null bs=1M >> "$6" 2>&1; rc=$?; t1=$(now)
  record "$1" w4 "$2" "${4}_s" "$(sub_t "$t0" "$t1")" s "$5"
  record "$1" w4 "$2" "${4}_MBps" "$(rate 1073.741824 "$(sub_t "$t0" "$t1")")" MB/s ""
  check "$1" w4 "$2" "${4}_exit" $rc "dd exit $rc"
}
walk() { # DIR -> "files dirs symlinks bytes" of the tree, one traversal
  find "$1" -printf '%y %s\n' | awk '{ n[$1]++; if ($1 == "f") s += $2 } END { printf "%d %d %d %.0f\n", n["f"], n["d"], n["l"], s }'
}
manifest() { # DIR OUT: OUT = sorted (type, mode, size, path, symlink target) of every entry (no size for directories); prints its sha256
  (cd "$1" && find . -printf '%y\t%m\t%s\t%P\t%l\n') | awk -F'\t' -v OFS='\t' '$1 == "d" { $3 = "-" } { print }' | LC_ALL=C sort > "$2"
  sha256sum < "$2" | cut -c1-16
}

# shellcheck disable=SC2016 # perl code: $ is perl's
PERL_CREATE='my ($d, $n) = @ARGV; for my $i (1 .. $n) { open(my $f, ">", "$d/f$i") or die "create $d/f$i: $!\n"; close($f) or die "close $d/f$i: $!\n"; }'
# shellcheck disable=SC2016
PERL_RENAME='my ($d, $n) = @ARGV; for my $i (1 .. $n) { rename("$d/f$i", "$d/g$i") or die "rename $d/f$i: $!\n"; }'
# shellcheck disable=SC2016
PERL_UNLINK='my ($d, $n) = @ARGV; for my $i (1 .. $n) { unlink("$d/g$i") or die "unlink $d/g$i: $!\n"; }'
# shellcheck disable=SC2016
PERL_APPEND='my ($root, $tag) = @ARGV; while (my $p = <STDIN>) { chomp $p; open(my $f, ">>", "$root/$p") or die "$root/$p: $!\n"; print $f "/* bloom bench $tag */\n"; close($f) or die "$root/$p: close: $!\n"; }'

# --- workload 1: archive extraction (+ workload 5 on the extracted tree) -----------------------------------------
w1_run() {
  local s=$1 r=$2 name=w1-r$2 dir l t0 t1 t2 rc frc ok mf vc
  dir=$(dir_of "$s" "$name"); l=$LOGS/$s-w1-r$r.log
  log "[$s] workload 1 run $r: tar xf linux-$KVER.tar"
  open_target "$s" "$name" "$dir" || { check "$s" w1 "$r" setup 1 "mount failed"; return 1; }
  cat "$KTAR" > /dev/null; sync # the archive in the page cache, nothing dirty before the timing
  t0=$(now); timeout "$STEP_TIMEOUT" tar -xf "$KTAR" -C "$dir" >> "$l" 2>&1; rc=$?; t1=$(now)
  durable "$s" "$dir"; frc=$?; t2=$(now)
  record "$s" w1 "$r" extract_s "$(sub_t "$t0" "$t1")" s "tar xf"
  record "$s" w1 "$r" durable_s "$(sub_t "$t1" "$t2")" s "$([ "$s" = local ] && echo sync || echo 'bloom flush')"
  record "$s" w1 "$r" total_s "$(sub_t "$t0" "$t2")" s "tar xf + durable"
  check "$s" w1 "$r" extract_exit $((rc + frc)) "tar exit $rc, durable exit $frc"
  remount "$s" "$name" "$dir" w1 "$r" || check "$s" w1 "$r" remount 1 "umount/mount failed"
  walk_tree "$s" "$r" "$dir" walk_s "find over the tree$([ "$s" = local ] && echo ', warm caches' || echo ', fresh mount')"
  walk_tree "$s" "$r" "$dir" walk_warm_s "find over the tree again, same $([ "$s" = local ] && echo directory || echo mount) (warm)"
  # the same types, modes, sizes, names and symlink targets as the local extraction (same tar, same umask)
  mf=$(manifest "$dir" "$l.manifest")
  if [ "$s" = local ]; then [ -s "$OUT/local-manifest" ] || echo "$mf" > "$OUT/local-manifest"
  elif [ -s "$OUT/local-manifest" ]; then
    [ "$mf" = "$(cat "$OUT/local-manifest")" ]; ok=$?; check "$s" w1 "$r" same_as_local $ok "manifest $mf, local $(cat "$OUT/local-manifest") (type, mode, size, path, symlink target; $l.manifest)"
  fi
  vc=0; if [ "$VERIFY_CONTENT" = all ] || { [ "$VERIFY_CONTENT" = first ] && [ "$r" = 1 ]; }; then vc=1; fi
  if [ $vc = 1 ]; then
    compare_tree "$s" "$r" "$dir" compare_s "$l.compare" "tar --compare: reads every file back$([ "$s" = local ] || echo ', fresh mount (after the walks)')"
    compare_tree "$s" "$r" "$dir" compare_warm_s "$l.compare-warm" "tar --compare again, same $([ "$s" = local ] && echo directory || echo mount) (warm)"
  fi
  if [ "$COLD" = 1 ]; then
    cold_step "$s" "$name" "$dir" w1 "$r" walk && walk_tree "$s" "$r" "$dir" walk_cold_s "find over the tree, cold (--cold)"
    [ $vc = 1 ] && cold_step "$s" "$name" "$dir" w1 "$r" compare && compare_tree "$s" "$r" "$dir" compare_cold_s "$l.compare-cold" "tar --compare, cold (--cold)"
  fi
  if [ "$s" != local ]; then
    bumount "$dir"
    has_w 5 && w5_run "$s" "$r" "$name"
    t0=$(now); "$BLOOM" "$name" delete-volume --yes >> "$LOGS/$s-volumes.log" 2>&1; rc=$?
    record "$s" w1 "$r" delete_volume_s "$(since "$t0")" s "delete-volume of the tree volume$(has_w 5 && echo ' (after workload 5)')"
    check "$s" w1 "$r" delete_volume $rc "exit $rc"
  else
    close_target "$s" "$name" "$dir"
  fi
}

# --- workload 5: Bloom operations on the volume holding the extracted tree ---------------------------------------
w5_run() {
  local s=$1 r=$2 vol=$3 m=$MNT/$1/w5-r$2 l=$LOGS/$1-w5-r$2.log t0 t1 t2 rc n small ok
  log "[$s] workload 5 run $r: branch operations on $vol"
  tcmd "$l" "$BLOOM" "$vol" commit main "kernel tree"; record "$s" w5 "$r" commit_tree_s "$EL" s "commit main (tree, never committed before)"; check "$s" w5 "$r" commit_tree $RC "exit $RC"
  tcmd "$l" "$BLOOM" "$vol" branch main exp; record "$s" w5 "$r" branch_tree_s "$EL" s "branch main exp"; check "$s" w5 "$r" branch_tree $RC "exit $RC"
  tcmd "$l" bmount "$vol" "$m" --branch exp; record "$s" w5 "$r" mount_branch_s "$EL" s "bloom mount --branch exp"
  [ $RC = 0 ] || { check "$s" w5 "$r" mount_branch 1 "mount failed"; return 1; }
  tcmd "$l" ls -la "$m" "$m/linux-$KVER"; record "$s" w5 "$r" list_root_s "$EL" s "ls -la of the root and the tree's top directory, fresh mount"
  t0=$(now); perl -e "$PERL_APPEND" "$m" "a$r" < "$CACHE/mod-a.txt" >> "$l" 2>&1; rc=$?; t1=$(now)
  durable "$s" "$m"; rc=$((rc + $?)); t2=$(now)
  record "$s" w5 "$r" modify_100_s "$(sub_t "$t0" "$t2")" s "append a line to 100 files + bloom flush (flush alone $(sub_t "$t1" "$t2") s)"
  check "$s" w5 "$r" modify_100 $rc "exit $rc"
  bumount "$m"
  tcmd "$l" "$BLOOM" "$vol" commit exp "100 files"; record "$s" w5 "$r" commit_branch_s "$EL" s "commit exp (100 changed files)"; check "$s" w5 "$r" commit_branch $RC "exit $RC"
  t0=$(now); "$BLOOM" "$vol" diff main exp > "$l.diff" 2>&1; rc=$?; record "$s" w5 "$r" diff_s "$(since "$t0")" s "diff main exp"
  n=$(grep -c '^M ' "$l.diff"); [ $rc = 0 ] && [ "$n" = 100 ]; ok=$?; check "$s" w5 "$r" diff_count $ok "$n modified path(s) listed, 100 expected; $(tail -n 1 "$l.diff")"
  t0=$(now); "$BLOOM" "$vol" merge exp main > "$l.merge" 2>&1; rc=$?; record "$s" w5 "$r" merge_ff_s "$(since "$t0")" s "$(head -n 1 "$l.merge")"
  check "$s" w5 "$r" merge_ff $rc "exit $rc"
  "$BLOOM" "$vol" diff main exp > "$l.diff2" 2>&1; n=$(tail -n 1 "$l.diff2")
  [ "${n%% *}" = 0 ]; ok=$?; check "$s" w5 "$r" merged_equal $ok "after the merge: $n"
  # a three-way merge: 100 other files changed on a new branch b2, one file changed on main meanwhile
  tcmd "$l" "$BLOOM" "$vol" branch main b2; check "$s" w5 "$r" branch_b2 $RC "exit $RC"
  bmount "$vol" "$m" --branch b2 && perl -e "$PERL_APPEND" "$m" "b$r" < "$CACHE/mod-b.txt" >> "$l" 2>&1 && durable "$s" "$m" && bumount "$m"; rc=$?
  bmount "$vol" "$m" && perl -e "$PERL_APPEND" "$m" "main$r" < "$CACHE/mod-main.txt" >> "$l" 2>&1 && durable "$s" "$m" && bumount "$m"; rc=$((rc + $?))
  check "$s" w5 "$r" prepare_3way $rc "exit $rc"
  t0=$(now); "$BLOOM" "$vol" merge b2 main > "$l.merge3" 2>&1; rc=$?; record "$s" w5 "$r" merge_3way_s "$(since "$t0")" s "$(head -n 1 "$l.merge3")"
  check "$s" w5 "$r" merge_3way $rc "exit $rc"
  # the same commit and branch on a volume of one file, for comparison
  small=w5small-r$r
  bmount "$small" "$m" && echo one > "$m/one.txt" && durable "$s" "$m" && bumount "$m"; check "$s" w5 "$r" prepare_small $? ""
  tcmd "$l" "$BLOOM" "$small" commit main "one file"; record "$s" w5 "$r" commit_small_s "$EL" s "commit main, volume of 1 file"
  tcmd "$l" "$BLOOM" "$small" branch main exp; record "$s" w5 "$r" branch_small_s "$EL" s "branch main exp, volume of 1 file"
  "$BLOOM" "$small" delete-volume --yes >> "$LOGS/$s-volumes.log" 2>&1
}

# --- workload 2: parallel build ---------------------------------------------------------------------------------
w2_run() {
  local s=$1 r=$2 name=w2-r$2 dir l t0 t1 t2 rc frc got ok
  dir=$(dir_of "$s" "$name"); l=$LOGS/$s-w2-r$r.log
  log "[$s] workload 2 run $r: cargo build -j$JOBS --offline"
  open_target "$s" "$name" "$dir" || { check "$s" w2 "$r" setup 1 "mount failed"; return 1; }
  tcmd "$l" tar -xf "$SRC_TAR" -C "$dir"; durable "$s" "$dir"
  record "$s" w2 "$r" copy_s "$EL" s "tar xf of client/ (2.5 MB, untimed in total_s)"
  sync
  t0=$(now)
  (cd "$dir/client" && env -u RUSTC_WRAPPER -u CARGO_BUILD_TARGET_DIR CARGO_TARGET_DIR="$dir/target" CARGO_TERM_COLOR=never \
    timeout "$STEP_TIMEOUT" cargo build -j"$JOBS" --offline) >> "$l" 2>&1
  rc=$?; t1=$(now)
  durable "$s" "$dir"; frc=$?; t2=$(now)
  record "$s" w2 "$r" build_s "$(sub_t "$t0" "$t1")" s "cargo build -j$JOBS --offline (debug)"
  record "$s" w2 "$r" durable_s "$(sub_t "$t1" "$t2")" s "$([ "$s" = local ] && echo sync || echo 'bloom flush')"
  record "$s" w2 "$r" total_s "$(sub_t "$t0" "$t2")" s "build + durable"
  check "$s" w2 "$r" build_exit $((rc + frc)) "cargo exit $rc, durable exit $frc$([ $rc = 0 ] || echo "; log kept: $l")"
  # what the build wrote, as the server has it (Bloom: after a new mount); the same number of files as on the local disk
  # (the bytes differ by a few KB: build files hold their absolute paths)
  remount "$s" "$name" "$dir" || check "$s" w2 "$r" remount 1 "umount/mount failed"
  got=$(walk "$dir/target"); record "$s" w2 "$r" target_files "${got%% *}" count "files in target/"; record "$s" w2 "$r" target_bytes "$(echo "$got" | cut -d' ' -f4)" bytes "bytes in target/"
  if [ "$s" = local ]; then [ -s "$OUT/local-w2-files" ] || echo "${got%% *}" > "$OUT/local-w2-files"
  elif [ -s "$OUT/local-w2-files" ]; then
    [ "${got%% *}" = "$(cat "$OUT/local-w2-files")" ]; ok=$?; check "$s" w2 "$r" target_like_local $ok "${got%% *} files in target/, local $(cat "$OUT/local-w2-files")"
  fi
  close_target "$s" "$name" "$dir"
}

# --- workload 3: metadata ---------------------------------------------------------------------------------------
w3_phase() { # STORE RUN PHASE PERL DIR: one timed phase + durable
  local s=$1 r=$2 p=$3 code=$4 d=$5 t0 t1 t2 rc frc
  t0=$(now); timeout "$STEP_TIMEOUT" perl -e "$code" "$d" "$NFILES" >> "$LOGS/$s-w3-r$r.log" 2>&1; rc=$?; t1=$(now)
  durable "$s" "$(dirname "$d")"; frc=$?; t2=$(now)
  record "$s" w3 "$r" "${p}_s" "$(sub_t "$t0" "$t2")" s "$p $NFILES files + durable (durable alone $(sub_t "$t1" "$t2") s)"
  record "$s" w3 "$r" "${p}_ops" "$(rate "$NFILES" "$(sub_t "$t0" "$t2")")" ops/s "$p"
  check "$s" w3 "$r" "$p" $((rc + frc)) "exit $rc, durable exit $frc"
}
w3_run() {
  local s=$1 r=$2 name=w3-r$2 dir n ok
  dir=$(dir_of "$s" "$name")
  log "[$s] workload 3 run $r: $NFILES files in one directory"
  open_target "$s" "$name" "$dir" || { check "$s" w3 "$r" setup 1 "mount failed"; return 1; }
  mkdir "$dir/m" && durable "$s" "$dir"; sync
  w3_phase "$s" "$r" create "$PERL_CREATE" "$dir/m"
  remount "$s" "$name" "$dir" || check "$s" w3 "$r" remount 1 "umount/mount failed"
  stat_files "$s" "$r" "$dir/m" stat "find -printf %s over $NFILES files$([ "$s" = local ] && echo ', warm dentry cache' || echo ', fresh mount')"
  stat_files "$s" "$r" "$dir/m" stat_warm "find -printf %s again, same $([ "$s" = local ] && echo directory || echo mount) (warm)"
  [ "$COLD" = 1 ] && cold_step "$s" "$name" "$dir" w3 "$r" stat && stat_files "$s" "$r" "$dir/m" stat_cold "find -printf %s over $NFILES files, cold (--cold)"
  w3_phase "$s" "$r" rename "$PERL_RENAME" "$dir/m"
  w3_phase "$s" "$r" delete "$PERL_UNLINK" "$dir/m"
  n=$(find "$dir/m" -mindepth 1 | wc -l); [ "$n" = 0 ]; ok=$?; check "$s" w3 "$r" empty_after_delete $ok "$n entries left"
  close_target "$s" "$name" "$dir"
}

# --- workload 4: throughput -------------------------------------------------------------------------------------
w4_run() {
  local s=$1 r=$2 name=w4-r$2 dir l t0 t1 t2 rc frc
  dir=$(dir_of "$s" "$name"); l=$LOGS/$s-w4-r$r.log
  log "[$s] workload 4 run $r: 1 GiB write, read"
  open_target "$s" "$name" "$dir" || { check "$s" w4 "$r" setup 1 "mount failed"; return 1; }
  cat "$RAND" > /dev/null; sync
  t0=$(now); timeout "$STEP_TIMEOUT" dd if="$RAND" of="$dir/big.bin" bs=1M >> "$l" 2>&1; rc=$?; t1=$(now)
  durable "$s" "$dir"; frc=$?; t2=$(now)
  record "$s" w4 "$r" write_s "$(sub_t "$t0" "$t2")" s "dd bs=1M + durable (durable alone $(sub_t "$t1" "$t2") s)"
  record "$s" w4 "$r" write_MBps "$(rate 1073.741824 "$(sub_t "$t0" "$t2")")" MB/s "1 MB = 10^6 bytes"
  check "$s" w4 "$r" write_exit $((rc + frc)) "dd exit $rc, durable exit $frc"
  remount "$s" "$name" "$dir" w4 "$r" || check "$s" w4 "$r" remount 1 "umount/mount failed"
  read_big "$s" "$r" "$dir/big.bin" read "dd bs=1M$([ "$s" = local ] && echo ', page cache (the file was just written)' || echo ', fresh mount')" "$l"
  read_big "$s" "$r" "$dir/big.bin" read_warm "dd bs=1M again, same $([ "$s" = local ] && echo directory || echo mount) (warm)" "$l"
  if [ "$s" = local ]; then
    t0=$(now); dd if="$dir/big.bin" of=/dev/null bs=1M iflag=direct >> "$l" 2>&1; rc=$?; t1=$(now)
    record "$s" w4 "$r" read_direct_s "$(sub_t "$t0" "$t1")" s "dd bs=1M iflag=direct (O_DIRECT: not from the page cache)"
    record "$s" w4 "$r" read_direct_MBps "$(rate 1073.741824 "$(sub_t "$t0" "$t1")")" MB/s ""
    check "$s" w4 "$r" read_direct_exit $rc "dd exit $rc"
  fi
  [ "$COLD" = 1 ] && cold_step "$s" "$name" "$dir" w4 "$r" read && read_big "$s" "$r" "$dir/big.bin" read_cold "dd bs=1M, cold (--cold)" "$l"
  cmp -s "$RAND" "$dir/big.bin"; check "$s" w4 "$r" content_equal $? "cmp with the source"
  close_target "$s" "$name" "$dir"
}

run_suite() { # STORE
  local s=$1 w r
  for w in 1 2 3 4; do
    has_w "$w" || continue
    if [ "$w" = 2 ] && [ "$s" = local ]; then
      # warm-up, untimed: the toolchain and the dependency sources in the page cache; proves --offline works
      log "[local] workload 2 warm-up build (untimed)"
      rm -rf "$LOCALDIR/w2-warmup" && mkdir -p "$LOCALDIR/w2-warmup" && tar -xf "$SRC_TAR" -C "$LOCALDIR/w2-warmup"
      (cd "$LOCALDIR/w2-warmup/client" && env -u RUSTC_WRAPPER CARGO_TARGET_DIR="$LOCALDIR/w2-warmup/target" CARGO_TERM_COLOR=never \
        cargo build -j"$JOBS" --offline) > "$LOGS/local-w2-warmup.log" 2>&1 || log "warm-up build failed (see $LOGS/local-w2-warmup.log)"
      rm -rf "$LOCALDIR/w2-warmup"
    fi
    for r in $(seq 1 "$RUNS"); do "w${w}_run" "$s" "$r"; done
  done
}

# --- servers ----------------------------------------------------------------------------------------------------
# The containers use the host network, bound to 127.0.0.1: a published port (-p) would put Docker's userland proxy
# (docker-proxy) between the server and PostgreSQL, and between the mount and RustFS, on every round trip.
wait_pg() { # PostgreSQL answers on TCP (the image's entrypoint first initialises with a server on the unix socket only)
  for _ in $(seq 1 90); do docker exec "$PG_NAME" psql -h 127.0.0.1 -U postgres -Atc 'select 1' > /dev/null 2>&1 && return 0; sleep 1; done
  return 1
}
awscli() { # ARGS: one aws-cli command against RustFS, in a short-lived container
  docker run --rm --name "bloom-bench-awscli-$((++AWSCLI_N))" --network host -e AWS_ACCESS_KEY_ID="$S3_KEY" -e AWS_SECRET_ACCESS_KEY="$S3_SECRET" \
    -e AWS_DEFAULT_REGION=us-east-1 "$AWSCLI_IMAGE" --endpoint-url "http://127.0.0.1:$S3_PORT" "$@" >> "$LOGS/docker-run.log" 2>&1
}
AWSCLI_N=0
start_pg() {
  docker run -d --rm --name "$PG_NAME" --network host -e PGPORT="$PG_PORT" -e POSTGRES_PASSWORD="$PG_PASS" "$PG_IMAGE" \
    -c listen_addresses=127.0.0.1 > "$LOGS/docker-run.log" 2>&1
  container_exists "$PG_NAME" && CONTAINERS+=("$PG_NAME")
  wait_pg || die "PostgreSQL did not start (see $LOGS/docker-run.log)"
}
start_rustfs() {
  docker run -d --rm --name "$RUSTFS_NAME" --network host -e RUSTFS_ADDRESS="127.0.0.1:$S3_PORT" -e RUSTFS_CONSOLE_ENABLE=false \
    -e RUSTFS_CONSOLE_ADDRESS="127.0.0.1:$S3_CONSOLE_PORT" -e RUSTFS_ACCESS_KEY="$S3_KEY" -e RUSTFS_SECRET_KEY="$S3_SECRET" "$RUSTFS_IMAGE" >> "$LOGS/docker-run.log" 2>&1
  container_exists "$RUSTFS_NAME" && CONTAINERS+=("$RUSTFS_NAME")
  for _ in $(seq 1 40); do awscli s3 mb "s3://$BUCKET" && return 0; sleep 2; done
  die "RustFS did not start or the bucket could not be created (see $LOGS/docker-run.log)"
}
wait_rustfs() { # RustFS answers: the bucket can be listed
  for _ in $(seq 1 40); do awscli s3 ls "s3://$BUCKET" && return 0; sleep 2; done
  return 1
}
start_server() { # STORE
  local s=$1 d=$SRVDIR/$1
  rm -rf "$d"; mkdir -p "$d" || die "cannot create $d"
  rand_hex 24 > "$d/token" && chmod 600 "$d/token"
  : > "$d/client.conf"
  {
    printf '[server]\nlisten = "127.0.0.1:%s"\nmetrics_listen = "127.0.0.1:%s"\n\n' "$GRPC_PORT" "$METRICS_PORT"
    printf '[database]\ndsn = "host=127.0.0.1 port=%s user=postgres password=%s dbname=postgres"\n\n' "$PG_PORT" "$PG_PASS"
    printf '[tls]\nplaintext = true\n\n[auth]\nstatic_token = true\ntoken_file = "token"\n\n'
    if [ "$s" = s3 ]; then
      printf '[object_store]\nkind = "s3"\nendpoint = "http://127.0.0.1:%s"\nbucket = "%s"\nregion = "us-east-1"\n' "$S3_PORT" "$BUCKET"
      printf 'access_key_id = "%s"\nsecret_access_key = "%s"\npath_style = true\nsignature_version = 4\n\n' "$S3_KEY" "$S3_SECRET"
    else
      mkdir -p "$d/objects"
      printf '[object_store]\nkind = "dir"\ndir = "objects"\nlisten = "127.0.0.1:%s"\npublic_url = "http://127.0.0.1:%s"\n\n' "$OBJ_PORT" "$OBJ_PORT"
    fi
    printf '[volumes]\nblock_prefixes = ["*"]\ndefault_quota_bytes = %s\n' "$QUOTA"
  } > "$d/bloom.toml"
  chmod 600 "$d/bloom.toml"
  launch_server "$s" || die "bloom-server did not start (see $LOGS/server-$s.log)"
  export BLOOM_URL="http://127.0.0.1:$GRPC_PORT" BLOOM_TOKEN_FILE="$d/token" BLOOM_CONFIG="$d/client.conf"
  "$BLOOM" volumes >> "$LOGS/$s-volumes.log" 2>&1 || die "bloom volumes failed against the new server"
}
launch_server() { # STORE: run bloom-server with the config start_server wrote; true once it listens
  local s=$1
  "$SERVER" --config "$SRVDIR/$s/bloom.toml" >> "$LOGS/server-$s.log" 2>&1 < /dev/null &
  SERVER_PID=$!
  for _ in $(seq 1 120); do port_busy "$GRPC_PORT" && return 0; kill -0 "$SERVER_PID" 2> /dev/null || return 1; sleep 0.5; done
  return 1
}
restart_backends() { # STORE VOLUME: restart bloom-server, PostgreSQL and (S3) RustFS (--cold); true when the new server serves VOLUME
  # bloom-server is restarted too: after a PostgreSQL restart, a running server's catalog calls (volumes, quota,
  # delete-volume) kept failing with "connection closed" in a test, while volume operations recovered
  local s=$1 vol=$2 c
  stop_server
  for c in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do docker restart -t 30 "$c" >> "$LOGS/docker-run.log" 2>&1 || { log "docker restart $c failed"; return 1; }; done
  wait_pg || { log "PostgreSQL does not answer after its restart"; return 1; }
  if [ "$s" = s3 ]; then wait_rustfs || { log "RustFS does not answer after its restart"; return 1; }; fi
  launch_server "$s" || { log "bloom-server did not start again (see $LOGS/server-$s.log)"; return 1; }
  "$BLOOM" volumes > "$LOGS/$s-volumes.last" 2>&1; cat "$LOGS/$s-volumes.last" >> "$LOGS/$s-volumes.log"
  grep -q "^$vol " "$LOGS/$s-volumes.last" || { log "the restarted server does not list volume $vol"; return 1; }
}

store_suite() { # STORE
  local s=$1
  CUR_STORE=$s
  log "=== store $s: starting PostgreSQL$([ "$s" = s3 ] && echo ', RustFS'), bloom-server"
  start_pg
  {
    echo "[$s] pg_server     $(docker exec "$PG_NAME" psql -h 127.0.0.1 -U postgres -Atc 'show server_version')"
    echo "[$s] pg_settings   $(docker exec "$PG_NAME" psql -h 127.0.0.1 -U postgres -Atc "select string_agg(name || '=' || current_setting(name), ' ' order by name) from pg_settings where name in ('shared_buffers','fsync','synchronous_commit','max_connections','max_wal_size','wal_level','full_page_writes','listen_addresses','port')")"
  } >> "$OUT/versions.txt"
  [ "$s" = s3 ] && start_rustfs
  start_server "$s"
  run_suite "$s"
  grep -m1 'bloom: options' "$LOGS/$s-mount.log" | sed "s/^/[$s] mount_options /" >> "$OUT/versions.txt"
  grep -m1 'bloom: chunk store' "$LOGS/$s-mount.log" | sed "s/^/[$s] mount_store   /" >> "$OUT/versions.txt"
  log "=== store $s: stopping"
  stop_server
  stop_containers
  rm -rf "$SRVDIR/$s/objects"
  CUR_STORE=none
}

summarize() {
  # median, min, max of every numeric metric; the ratio of a Bloom median to the local median of the same metric
  awk -F'\t' 'NR > 1 && $6 != "check"' "$TSV" | sort -t$'\t' -k1,1 -k2,2 -k4,4 -k5,5g |
    awk -F'\t' -v OFS='\t' '
      function out() { if (n == 0) return; med = (n % 2) ? v[(n + 1) / 2] : (v[n / 2] + v[n / 2 + 1]) / 2; print ps, pw, pm, n, med, v[1], v[n], pu }
      { k = $1 FS $2 FS $4; if (k != pk) { out(); n = 0; pk = k; ps = $1; pw = $2; pm = $4; pu = $6 } v[++n] = $5 }
      END { out() }' > "$OUT/summary.tsv.body"
  { printf 'store\tworkload\tmetric\truns\tmedian\tmin\tmax\tunit\n'; cat "$OUT/summary.tsv.body"; } > "$OUT/summary.tsv"
  awk -F'\t' 'NR == FNR { if ($1 == "local") L[$2 FS $3] = $5; next }
    FNR == 1 { printf "%-6s %-3s %-18s %4s %12s %12s %12s  %-6s %s\n", "store", "w", "metric", "runs", "median", "min", "max", "unit", "x local"; next }
    { k = $2 FS $3; r = ($1 != "local" && (k in L) && L[k] + 0 > 0) ? sprintf("%.2f", $5 / L[k]) : ""
      f = ($8 == "count" || $8 == "bytes") ? "%-6s %-3s %-18s %4d %12.0f %12.0f %12.0f  %-6s %s\n" : "%-6s %-3s %-18s %4d %12.3f %12.3f %12.3f  %-6s %s\n"
      printf f, $1, $2, $3, $4, $5, $6, $7, $8, r }' \
    "$OUT/summary.tsv.body" "$OUT/summary.tsv" > "$OUT/summary.txt"
  rm -f "$OUT/summary.tsv.body"
  awk -F'\t' '$6 == "check" && $5 != "ok"' "$TSV" > "$OUT/failed-checks.tsv"
  {
    echo
    echo "x local: Bloom median / local median (times: above 1 = slower; rates: below 1 = slower)"
    echo "checks: $(awk -F'\t' '$6 == "check"' "$TSV" | wc -l), failed: $(wc -l < "$OUT/failed-checks.tsv") (failed-checks.tsv)"
  } >> "$OUT/summary.txt"
}

# --- main -------------------------------------------------------------------------------------------------------
T_START=$(now)
log "bench.sh: stores ${STORE_LIST[*]}, runs $RUNS, workloads $WORKLOADS, local baseline $([ $LOCAL = 1 ] && echo yes || echo no), cold $([ $COLD = 1 ] && echo yes || echo no), results in $OUT"
preflight
prepare_inputs
versions
if [ $LOCAL = 1 ]; then CUR_STORE=local; log "=== local disk: $LOCALDIR"; run_suite local; CUR_STORE=none; fi
for st in "${STORE_LIST[@]}"; do store_suite "$st"; done
summarize
log "done in $(since "$T_START") s; results: $OUT"
cat "$OUT/summary.txt"
