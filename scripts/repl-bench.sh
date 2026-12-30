#!/bin/sh
# Benchmarks the replication (master -> replica) of our implementation against
# a real Redis 8.2, on the same machine, in the same topology.
#
# Both pairs run on localhost: our master/replica and a real redis-server
# master/replica. The script runs the seven metrics of the replication
# milestone (M22+M23): master throughput overhead, pipeline overhead + replica
# queue stability, WAIT latency, replication lag, full sync time, partial
# resync and interop in both directions.
#
# Usage: scripts/repl-bench.sh
#
# Ports (overridable via env):
#   OUR_MASTER   6380   our master
#   OUR_REPLICA  6382   our replica
#   REDIS_MASTER 6379   real redis master
#   REDIS_REPLICA 6381  real redis replica
#   INTEROP_REAL 6383   real redis replica of our master (interop A)
#   INTEROP_OURS 6384   our replica of the real master (interop B)
#   FS_OURS      6386   fresh our replica for the full-sync timing
#   FS_REDIS     6385   fresh real replica for the full-sync timing

set -u

OUR_MASTER=${OUR_MASTER:-6380}
OUR_REPLICA=${OUR_REPLICA:-6382}
REDIS_MASTER=${REDIS_MASTER:-6379}
REDIS_REPLICA=${REDIS_REPLICA:-6381}
INTEROP_REAL=${INTEROP_REAL:-6383}
INTEROP_OURS=${INTEROP_OURS:-6384}
FS_OURS=${FS_OURS:-6386}
FS_REDIS=${FS_REDIS:-6385}

# Benchmark parameters.
BENCH_BASE="-t set,get -n 200000 -c 50 -r 200000"
BENCH_PIPE="-t set -n 500000 -c 50 -P 100 -r 500000"
PRELOAD_N=1000000
WAIT_N=20000

DIR=$(mktemp -d)
OUR_BIN="$DIR/redis-implements"
REPL_BIN="$DIR/repl-bench"
PIDS=""

log()  { printf '%s\n' "$*"; }
die()  { printf 'repl-bench: %s\n' "$*" >&2; exit 1; }

cleanup() {
  for p in $PIDS; do
    kill "$p" 2>/dev/null || true
  done
  for p in $REDIS_MASTER $REDIS_REPLICA $INTEROP_REAL $FS_REDIS; do
    redis-cli -p "$p" shutdown nosave >/dev/null 2>&1 || true
  done
  rm -rf /tmp/repl-bench-last 2>/dev/null || true
  cp -r "$DIR" /tmp/repl-bench-last 2>/dev/null || true
  rm -rf "$DIR"
}
trap cleanup EXIT

command -v redis-server >/dev/null 2>&1 || die "redis-server is not installed"
command -v redis-cli >/dev/null 2>&1 || die "redis-cli is not installed"
command -v redis-benchmark >/dev/null 2>&1 || die "redis-benchmark is not installed"
command -v go >/dev/null 2>&1 || die "go is not installed"

go build -o "$OUR_BIN" ./cmd/redis-server || die "build of redis-server failed"
go build -o "$REPL_BIN" ./cmd/repl-bench || die "build of repl-bench failed"

# track starts a background process and remembers its PID for cleanup.
track() { PIDS="$PIDS $!"; }

start_ours() {
  port=$1; shift
  "$OUR_BIN" --port "$port" --dir "$DIR" "$@" >"$DIR/ours-$port.log" 2>&1 &
  track
}

start_redis() {
  port=$1; shift
  redis-server --port "$port" --dir "$DIR" --save '' --appendonly no \
    --repl-diskless-sync-delay 0 --daemonize yes --logfile "$DIR/redis-$port.log" "$@" >/dev/null 2>&1
}

wait_ping() {
  port=$1
  i=0
  while [ "$i" -lt 200 ]; do
    if redis-cli -p "$port" PING >/dev/null 2>&1; then
      return 0
    fi
    i=$((i+1))
    sleep 0.05
  done
  die "server on $port did not answer PING"
}

# wait_link polls a replica's INFO until master_link_status is the given value.
wait_link() {
  port=$1; status=$2; timeout=$3
  i=0
  while [ "$i" -lt "$timeout" ]; do
    s=$(redis-cli -p "$port" INFO replication 2>/dev/null | grep -a -m1 'master_link_status:' | cut -d: -f2 | tr -d '\r')
    if [ "$s" = "$status" ]; then
      return 0
    fi
    i=$((i+1))
    sleep 0.05
  done
  return 1
}

rps() {
  port=$1; shift
  redis-benchmark -h 127.0.0.1 -p "$port" "$@" --csv 2>/dev/null |
    awk -F, 'NR>1 { gsub(/"/,"",$1); gsub(/"/,"",$2); printf "  %-6s %s rps\n", $1, $2 }'
}

# best_rps runs the benchmark three times and prints the best rps per test
# (the machine is shared, so a single run is noisy).
best_rps() {
  port=$1; shift
  : > "$DIR/best.csv"
  i=0
  while [ "$i" -lt 3 ]; do
    redis-benchmark -h 127.0.0.1 -p "$port" "$@" --csv 2>/dev/null >> "$DIR/best.csv"
    i=$((i + 1))
  done
  awk -F, '
    NR>0 {
      gsub(/"/,"",$1); gsub(/"/,"",$2)
      if ($1 != "test" && $1 != "") {
        v = $2 + 0
        if (!($1 in max) || v > max[$1]) max[$1] = v
      }
    }
    END {
      if ("SET" in max) printf "  SET    %.2f rps (best of 3)\n", max["SET"]
      if ("GET" in max) printf "  GET    %.2f rps (best of 3)\n", max["GET"]
    }' "$DIR/best.csv"
}

replica_addr() {
  port=$1
  redis-cli -p "$port" CLIENT LIST 2>/dev/null |
    grep -m1 -E 'cmd=(psync|replconf)' |
    awk '{ for (i=1; i<=NF; i++) if ($i ~ /^addr=/) { sub(/^addr=/,"",$i); print $i; exit } }'
}

# ---------------------------------------------------------------------------

log "=== building and starting the masters ==="
start_ours "$OUR_MASTER"
start_redis "$REDIS_MASTER"
wait_ping "$OUR_MASTER"
wait_ping "$REDIS_MASTER"

log
log "=== M1: master throughput, without vs with a connected replica ==="
log "-- our master alone --"
best_rps "$OUR_MASTER" $BENCH_BASE
log "-- redis master alone --"
best_rps "$REDIS_MASTER" $BENCH_BASE

start_ours "$OUR_REPLICA" --replicaof "127.0.0.1 $OUR_MASTER"
start_redis "$REDIS_REPLICA" --replicaof "127.0.0.1 $REDIS_MASTER"
"$REPL_BIN" ready -addr "127.0.0.1:$OUR_REPLICA" -timeout 60000 >/dev/null
"$REPL_BIN" ready -addr "127.0.0.1:$REDIS_REPLICA" -timeout 60000 >/dev/null

log "-- our master + our replica --"
best_rps "$OUR_MASTER" $BENCH_BASE
log "-- redis master + redis replica --"
best_rps "$REDIS_MASTER" $BENCH_BASE

log
log "=== M2: pipeline SET with a connected replica (queue stability) ==="
log "-- our master --"
rps "$OUR_MASTER" $BENCH_PIPE
log "  our replica master_link_status:up = $(redis-cli -p "$OUR_REPLICA" INFO replication 2>/dev/null | grep -c 'master_link_status:up')"
log "-- redis master --"
rps "$REDIS_MASTER" $BENCH_PIPE
log "  redis replica master_link_status:up = $(redis-cli -p "$REDIS_REPLICA" INFO replication 2>/dev/null | grep -c 'master_link_status:up')"

log
log "=== M3: WAIT latency (SET + WAIT 1, persistent connection) ==="
# M2 may have disconnected our replica under the deep pipeline: wait until
# both replicas are attached again so the measurement starts from a healthy
# link.
"$REPL_BIN" ready -addr "127.0.0.1:$OUR_REPLICA" -timeout 60000 >/dev/null
"$REPL_BIN" ready -addr "127.0.0.1:$REDIS_REPLICA" -timeout 60000 >/dev/null
log "-- our master --"
"$REPL_BIN" wait -addr "127.0.0.1:$OUR_MASTER" -replicas 1 -timeout 2000 -n "$WAIT_N"
log "-- redis master --"
"$REPL_BIN" wait -addr "127.0.0.1:$REDIS_MASTER" -replicas 1 -timeout 2000 -n "$WAIT_N"

log
log "=== M4: replication lag under sustained SET load ==="
log "-- our master --"
redis-benchmark -h 127.0.0.1 -p "$OUR_MASTER" -t set -n 2000000 -c 50 -r 100000 >/dev/null 2>&1 &
BENCH_PID=$!
sleep 1
"$REPL_BIN" lag -addr "127.0.0.1:$OUR_MASTER" -interval 200 -n 40
wait "$BENCH_PID"
log "-- redis master --"
redis-benchmark -h 127.0.0.1 -p "$REDIS_MASTER" -t set -n 2000000 -c 50 -r 100000 >/dev/null 2>&1 &
BENCH_PID=$!
sleep 1
"$REPL_BIN" lag -addr "127.0.0.1:$REDIS_MASTER" -interval 200 -n 40
wait "$BENCH_PID"

log
log "=== M6: partial resync after the replica connection is killed ==="
log "-- our pair --"
"$REPL_BIN" ready -addr "127.0.0.1:$OUR_REPLICA" -timeout 60000 >/dev/null
our_addr=$(replica_addr "$OUR_MASTER")
if [ -n "$our_addr" ]; then
  log "  replica connection: $our_addr"
  our_before=$(grep -c 'partial resync accepted' "$DIR/ours-$OUR_MASTER.log" 2>/dev/null || true)
  redis-cli -p "$OUR_MASTER" CLIENT KILL ADDR "$our_addr" >/dev/null
  wait_link "$OUR_REPLICA" down 200 || log "  (replica did not report a down state)"
  our_rec_ms=$("$REPL_BIN" ready -addr "127.0.0.1:$OUR_REPLICA" -timeout 60000)
  log "  reconnect: ${our_rec_ms} ms"
  our_after=$(grep -c 'partial resync accepted' "$DIR/ours-$OUR_MASTER.log" 2>/dev/null || true)
  if [ "${our_after:-0}" -gt "${our_before:-0}" ]; then
    log "  resync: PARTIAL"
  else
    log "  resync: FULL (no partial resync in the master log)"
  fi
else
  log "  no replica connection found (skipping)"
fi

log "-- redis pair --"
"$REPL_BIN" ready -addr "127.0.0.1:$REDIS_REPLICA" -timeout 60000 >/dev/null
redis_addr=$(replica_addr "$REDIS_MASTER")
if [ -n "$redis_addr" ]; then
  log "  replica connection: $redis_addr"
  redis_before=$(grep -c 'Starting BGSAVE' "$DIR/redis-$REDIS_MASTER.log" 2>/dev/null || true)
  redis-cli -p "$REDIS_MASTER" CLIENT KILL ADDR "$redis_addr" >/dev/null
  wait_link "$REDIS_REPLICA" down 200 || log "  (replica did not report a down state)"
  redis_rec_ms=$("$REPL_BIN" ready -addr "127.0.0.1:$REDIS_REPLICA" -timeout 60000)
  log "  reconnect: ${redis_rec_ms} ms"
  redis_after=$(grep -c 'Starting BGSAVE' "$DIR/redis-$REDIS_MASTER.log" 2>/dev/null || true)
  if [ "${redis_after:-0}" -gt "${redis_before:-0}" ]; then
    log "  resync: FULL"
  else
    log "  resync: PARTIAL (no new BGSAVE in the master log)"
  fi
else
  log "  no replica connection found (skipping)"
fi

log
log "=== M5: full sync time of a preloaded master (N=$PRELOAD_N keys) ==="
log "-- preloading our master --"
redis-benchmark -h 127.0.0.1 -p "$OUR_MASTER" -t set -n "$PRELOAD_N" -r "$PRELOAD_N" -c 50 >/dev/null 2>&1
log "-- preloading redis master --"
redis-benchmark -h 127.0.0.1 -p "$REDIS_MASTER" -t set -n "$PRELOAD_N" -r "$PRELOAD_N" -c 50 >/dev/null 2>&1

start_ours "$FS_OURS" --replicaof "127.0.0.1 $OUR_MASTER"
our_sync_ms=$("$REPL_BIN" ready -addr "127.0.0.1:$FS_OURS" -timeout 120000)
log "our full sync: ${our_sync_ms} ms"

start_redis "$FS_REDIS" --replicaof "127.0.0.1 $REDIS_MASTER"
redis_sync_ms=$("$REPL_BIN" ready -addr "127.0.0.1:$FS_REDIS" -timeout 120000)
log "redis full sync: ${redis_sync_ms} ms"

log "our DBSIZE master / fresh replica: $(redis-cli -p "$OUR_MASTER" DBSIZE) / $(redis-cli -p "$FS_OURS" DBSIZE)"
log "redis DBSIZE master / fresh replica: $(redis-cli -p "$REDIS_MASTER" DBSIZE) / $(redis-cli -p "$FS_REDIS" DBSIZE)"

log
log "=== M7: interop ==="
log "-- A: real redis replica of our master --"
start_redis "$INTEROP_REAL" --replicaof "127.0.0.1 $OUR_MASTER"
"$REPL_BIN" ready -addr "127.0.0.1:$INTEROP_REAL" -timeout 60000 >/dev/null
redis-cli -p "$OUR_MASTER" SET interop_a hello >/dev/null
log "  our master -> real replica GET: $(redis-cli -p "$INTEROP_REAL" GET interop_a)"
log "  WAIT on our master: $(redis-cli -p "$OUR_MASTER" WAIT 1 2000)"

log "-- B: our replica of the real redis master --"
start_ours "$INTEROP_OURS" --replicaof "127.0.0.1 $REDIS_MASTER"
"$REPL_BIN" ready -addr "127.0.0.1:$INTEROP_OURS" -timeout 60000 >/dev/null
redis-cli -p "$REDIS_MASTER" SET interop_b world >/dev/null
log "  redis master -> our replica GET: $(redis-cli -p "$INTEROP_OURS" GET interop_b)"
log "  WAIT on redis master: $(redis-cli -p "$REDIS_MASTER" WAIT 1 2000)"

log
log "done"
