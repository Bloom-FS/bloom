#!/bin/bash
# bloom-pg.sh: run Bloom on this machine: a private PostgreSQL 18, a local object store and bloom-server. No root, no package manager.
#   bloom-pg.sh start       everything in one go: install PostgreSQL if needed, start it, start the server, print what to do next
#   eval "$(bloom-pg.sh env)"  point the `bloom` CLI at this server (BLOOM_URL, BLOOM_CA, BLOOM_TOKEN_FILE, PATH)
#   bloom-pg.sh install     put a relocatable PostgreSQL 18 into $BLOOMD_PG_HOME/pgroot (once): from $BLOOMD_PG_TARBALL (a postgres-*-linux-x86_64.tar.gz + .sha256 next to it)
#                         or, when unset, with `mise install postgres@18.4` (prebuilt binaries, no root)
#   bloom-pg.sh start       initdb on first use, start PostgreSQL, then the server (both nice 10), wait until both answer.
#                         Defaults, each only when the variable is not set: BLOOMD_CHUNK_STORE=dir in $BLOOMD_PG_HOME/objects (served by the server's stand-in S3 listener on 127.0.0.1:$BLOOMD_OBJECTS_PORT, 38720),
#                         BLOOMD_BLOCK_VOLUMES='*' (every volume keeps its file data in the object store), BLOOMD_TAGS=1, BLOOMD_BRANCH_GC=1, BLOOMD_XATTR=1.
#                         Tests set BLOOMD_CHUNK_STORE=off and BLOOMD_BLOCK_VOLUMES= (empty) to get the plain server.
#   bloom-pg.sh stop        stop the server, then PostgreSQL (fast shutdown); safe to run twice
#   bloom-pg.sh status      pids, ports, data-dir size, a one-line health check
#   bloom-pg.sh psql [..]   psql on the private database
#   bloom-pg.sh logs        tail both logs
# Everything lives under $BLOOMD_PG_HOME (default ~/workspace/bloom-pg): pgroot/ (PostgreSQL binaries), data/ (database cluster), objects/ (local object store), run/ (pidfiles, token, logs).
# Nothing else is written outside it, except the symlinks fix_dirs may need (see fix_dirs below). The data directory is bounded: max_wal_size 1 GB; `status` prints its size.
# Ports (loopback only): BLOOMD_PG_PORT 45432 (PostgreSQL), BLOOMD_PORT 38711 (gRPC, plaintext, loopback), BLOOMD_METRICS_PORT 39711 (Prometheus).
# Every BLOOMD_* variable already set in the environment when `start` runs is inherited by the server (BLOOMD_BLOCK_VOLUMES, BLOOMD_CHUNK_STORE, BLOOMD_VOLUME_QUOTA_BYTES, BLOOMD_XATTR, BLOOMD_GC_*, ...).
# TLS instead of plaintext: set TLS_CERT and TLS_KEY (PEM files) before `start`; then BLOOMD_PLAINTEXT is not set.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
BLOOMD_PG_HOME=${BLOOMD_PG_HOME:-$HOME/workspace/bloom-pg}
PGPORT=${BLOOMD_PG_PORT:-45432}; GRPC=${BLOOMD_PORT:-38711}; METRICS=${BLOOMD_METRICS_PORT:-39711}; OBJPORT=${BLOOMD_OBJECTS_PORT:-38720}
PGROOT=$BLOOMD_PG_HOME/pgroot; DATA=$BLOOMD_PG_HOME/data; RUN=$BLOOMD_PG_HOME/run
# the server binary: $BLOOMD_SERVER_BIN, else the release build of this repo
SRV=${BLOOMD_SERVER_BIN:-$HERE/../server/target/release/bloom-server}
# the CLI: $BLOOM_BIN, else the release build of this repo
CLI=${BLOOM_BIN:-$(cd "$HERE/.." && pwd)/client/target/release/bloom}
export PATH="$PGROOT/bin:$PATH" LD_LIBRARY_PATH="$PGROOT/lib:${LD_LIBRARY_PATH:-}"
die() { echo "bloom-pg: $*" >&2; exit 1; }
alive() { [ -f "$1" ] && kill -0 "$(head -1 "$1" 2>/dev/null)" 2>/dev/null; }

fix_dirs() {
  # The prebuilt binaries were configured under another prefix and do NOT find their share/ and lib/ when moved (pg_config --sharedir still prints the build path).
  # Point every compiled-in directory that does not exist here at the unpacked tree with a symlink (the only thing this script writes outside $BLOOMD_PG_HOME).
  for d in sharedir pkglibdir libdir; do
    want=$("$PGROOT/bin/pg_config" --$d 2>/dev/null) || continue
    case "$want" in "$PGROOT"/*) continue ;; esac
    [ -e "$want" ] && continue
    sub=$(basename "$want"); [ -d "$PGROOT/$sub" ] || continue
    mkdir -p "$(dirname "$want")" && ln -sfn "$PGROOT/$sub" "$want" || die "cannot create $want -> $PGROOT/$sub (the PG binaries look for $d there)"
  done
}

install_pg() {
  [ -x "$PGROOT/bin/postgres" ] && { fix_dirs; echo "already installed in $PGROOT"; return; }
  mkdir -p "$PGROOT"
  if [ -n "${BLOOMD_PG_TARBALL:-}" ]; then
    [ -f "$BLOOMD_PG_TARBALL" ] || die "BLOOMD_PG_TARBALL=$BLOOMD_PG_TARBALL not found"
    if [ -f "$BLOOMD_PG_TARBALL.sha256" ]; then ( cd "$(dirname "$BLOOMD_PG_TARBALL")" && sha256sum -c "$(basename "$BLOOMD_PG_TARBALL").sha256" >/dev/null ) || die "checksum of $BLOOMD_PG_TARBALL does not match"; fi
    tar -xzf "$BLOOMD_PG_TARBALL" -C "$PGROOT" || die "unpack failed"
  else
    command -v mise >/dev/null || die "set BLOOMD_PG_TARBALL=<postgres-*-linux-x86_64.tar.gz> or install mise (https://mise.jdx.dev)"
    mise install postgres@18.4 >/dev/null 2>&1 || die "mise install postgres@18.4 failed"
    cp -a "$(mise where postgres@18.4)/." "$PGROOT/" || die "copy from mise failed"
  fi
  [ -x "$PGROOT/bin/postgres" ] || die "no bin/postgres in $PGROOT after install"
  fix_dirs
  echo "installed PostgreSQL into $PGROOT"
}

start() {
  [ -x "$PGROOT/bin/postgres" ] && fix_dirs || install_pg
  [ -x "$SRV" ] || die "no server binary at $SRV (cargo build --release --locked in server/, or set BLOOMD_SERVER_BIN)"
  mkdir -p "$RUN"
  if [ ! -f "$DATA/PG_VERSION" ]; then
    initdb -D "$DATA" -U bloom --auth=trust -E UTF8 --locale=C >"$RUN/initdb.log" 2>&1 || die "initdb failed, see $RUN/initdb.log"
    cat >> "$DATA/postgresql.conf" <<EOF
# --- bloom-fs private instance (bloom-pg.sh) ---
listen_addresses = '127.0.0.1'
port = $PGPORT
unix_socket_directories = ''
max_connections = 120
shared_buffers = 128MB
work_mem = 4MB
maintenance_work_mem = 64MB
max_wal_size = 1GB
min_wal_size = 80MB
checkpoint_timeout = 5min
synchronous_commit = on
fsync = on
full_page_writes = on
wal_compression = on
autovacuum_naptime = 10s
autovacuum_max_workers = 4
autovacuum_vacuum_cost_limit = 2000
autovacuum_vacuum_cost_delay = 2ms
log_min_messages = warning
log_line_prefix = '%t [%p] '
EOF
  fi
  if ! alive "$DATA/postmaster.pid"; then
    nice -n 10 pg_ctl -D "$DATA" -l "$RUN/postgres.log" -w -t 60 start >/dev/null || die "PostgreSQL did not start, see $RUN/postgres.log"
  fi
  psql -h 127.0.0.1 -p "$PGPORT" -U bloom -d postgres -Atc "select 1" >/dev/null 2>&1 || die "PostgreSQL does not answer on port $PGPORT"
  [ -f "$RUN/token" ] || { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$RUN/token"; echo >> "$RUN/token"; chmod 600 "$RUN/token"; }
  if alive "$RUN/server.pid"; then echo "server already running (pid $(cat "$RUN/server.pid"))"; else
    envs=(BLOOMD_PG_DSN="host=127.0.0.1 port=$PGPORT user=bloom dbname=postgres" LISTEN="127.0.0.1:$GRPC" METRICS_LISTEN="127.0.0.1:$METRICS" TOKEN_FILE="$RUN/token" RUST_LOG="${RUST_LOG:-info,tokio_postgres=warn}")
    if [ -n "${TLS_CERT:-}" ] && [ -n "${TLS_KEY:-}" ]; then envs+=(TLS_CERT="$TLS_CERT" TLS_KEY="$TLS_KEY"); else envs+=(BLOOMD_PLAINTEXT=1); fi
    # a ready-to-mount setup unless the caller chose otherwise: a local object store, every volume a block volume, the optional features on
    if [ -z "${BLOOMD_CHUNK_STORE+x}" ]; then mkdir -p "$BLOOMD_PG_HOME/objects"
      envs+=(BLOOMD_CHUNK_STORE=dir BLOOMD_CHUNK_DIR="$BLOOMD_PG_HOME/objects" BLOOMD_CHUNK_STANDIN_LISTEN="127.0.0.1:$OBJPORT" BLOOMD_CHUNK_PUBLIC_URL="http://127.0.0.1:$OBJPORT"); fi
    [ -z "${BLOOMD_BLOCK_VOLUMES+x}" ] && envs+=(BLOOMD_BLOCK_VOLUMES='*')
    for f in BLOOMD_TAGS BLOOMD_BRANCH_GC BLOOMD_XATTR; do [ -z "${!f+x}" ] && envs+=("$f=1"); done
    nohup nice -n 10 env "${envs[@]}" "$SRV" > "$RUN/server.log" 2>&1 &
    echo $! > "$RUN/server.pid"
    for _ in $(seq 1 60); do (echo > /dev/tcp/127.0.0.1/$GRPC) 2>/dev/null && break; alive "$RUN/server.pid" || die "the server exited, see $RUN/server.log"; sleep 0.5; done
    (echo > /dev/tcp/127.0.0.1/$GRPC) 2>/dev/null || die "the server does not listen on $GRPC, see $RUN/server.log"
  fi
  echo "up: PostgreSQL 127.0.0.1:$PGPORT (user bloom), bloom-server http://127.0.0.1:$GRPC, metrics 127.0.0.1:$METRICS"
  echo "token file: $RUN/token   server: $SRV   home: $BLOOMD_PG_HOME"
  if [ -z "${BLOOMD_QUIET:-}" ]; then
    echo
    echo "Next:"
    echo "  eval \"\$($0 env)\"                      # the bloom CLI now talks to this server"
    echo "  mkdir -p ~/bloom-demo && bloom demo mount ~/bloom-demo    # the volume 'demo' is created by its first mount"
    echo "  bloom demo branch main experiment       # then: bloom demo mount <dir> --branch experiment"
    echo "  bloom umount ~/bloom-demo; $0 stop"
    [ -x "$CLI" ] || echo "(build the CLI first: cd client && cargo build --release --locked -p bloom-fs --bin bloom)"
  fi
  return 0
}

envvars() {
  echo "export BLOOM_URL=http://127.0.0.1:$GRPC BLOOM_CA=- BLOOM_TOKEN_FILE=$RUN/token"
  [ -x "$CLI" ] && echo "export PATH=\"$(dirname "$CLI"):\$PATH\""
  return 0
}

stop() {
  if alive "$RUN/server.pid"; then kill "$(cat "$RUN/server.pid")"; for _ in $(seq 1 40); do alive "$RUN/server.pid" || break; sleep 0.25; done; alive "$RUN/server.pid" && kill -9 "$(cat "$RUN/server.pid")"; fi
  rm -f "$RUN/server.pid"
  if [ -x "$PGROOT/bin/pg_ctl" ] && alive "$DATA/postmaster.pid"; then pg_ctl -D "$DATA" -m fast -w -t 60 stop >/dev/null; fi
  echo "stopped"
}

status() {
  alive "$RUN/server.pid" && echo "server: running pid $(cat "$RUN/server.pid") on 127.0.0.1:$GRPC" || echo "server: stopped"
  alive "$DATA/postmaster.pid" && echo "postgres: running pid $(head -1 "$DATA/postmaster.pid") on 127.0.0.1:$PGPORT" || echo "postgres: stopped"
  [ -d "$DATA" ] && echo "data dir: $(du -sh "$DATA" 2>/dev/null | cut -f1) (WAL bounded by max_wal_size 1GB)"
  if alive "$DATA/postmaster.pid"; then psql -h 127.0.0.1 -p "$PGPORT" -U bloom -d postgres -Atc "select 'volumes: '||count(*) from bloom_meta.volumes" 2>/dev/null || echo "volumes: (none yet)"; fi
}

case "${1:-}" in
  install) install_pg ;;
  start) start ;;
  env) envvars ;;
  stop) stop ;;
  status) status ;;
  psql) shift; exec psql -h 127.0.0.1 -p "$PGPORT" -U bloom -d postgres "$@" ;;
  logs) tail -n 40 "$RUN/postgres.log" "$RUN/server.log" ;;
  *) sed -n '2,18p' "$0"; exit 2 ;;
esac
