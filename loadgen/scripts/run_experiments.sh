#!/usr/bin/env bash
# Runs the whole experiment (default 36 runs: C1-C4 x 1/20/100 workers x 3 repetitions).
# Runs on the LOAD GENERATOR machine (Linux). Controls the Redis machine over SSH.
#
# Usage:
#   cp scripts/experiment.conf.example experiment.conf   # then edit IP, user...
#   tmux new -s bench                                      # keeps running if the connection drops
#   ./scripts/run_experiments.sh experiment.conf
#
# Environment variables for quick tests (they override the config file):
#   DURATION=60s WARMUP=10s OUT_DIR=results_pilot ONLY="C1_c20 C2_c20" ./scripts/run_experiments.sh experiment.conf
#   DRY_RUN=1 ./scripts/run_experiments.sh experiment.conf     # only print the run order, run nothing
#
# Each run:
#   1. Stop Redis, wipe the old data, start Redis in the right mode C1..C4.
#   2. Start vmstat and iostat (one line per second, with timestamps) on both machines.
#   3. Run loadgen.
#   4. Stop vmstat/iostat, fetch the vmstat/iostat files and the Redis log from the Redis machine.
# When the script is started again, it SKIPS the runs that are already done (have summary.json),
# so the 36 runs can be split over several nights.
#
# Result file layout (OUT_DIR is results by default):
#   results/plan.txt, results/experiment.log, results/hosts_*.txt   shared by the whole experiment
#   results/C3_c20_run1/C3_c20_run1_*                               10 files of ONE run:
#       summary.json, raw.bin, per_second.csv, redis_info.csv, loadgen.log (from loadgen)
#       vmstat_loadgen.txt, iostat_loadgen.txt, vmstat_redis.txt, iostat_redis.txt, redis.log
#   results/failed/<time>_C3_c20_run1/                               incomplete run, moved away
set -uo pipefail

# ---------- read the config ----------
CONF="${1:-experiment.conf}"
# Environment variables set by the user win over the config file.
OVERRIDES=$(for v in DURATION WARMUP OUT_DIR ONLY DRY_RUN REDIS_SSH LOADGEN PAUSE_BETWEEN; do
    [[ -n "${!v+x}" ]] && printf '%s=%q\n' "$v" "${!v}"; done)
if [[ ! -f "$CONF" ]]; then echo "config file not found: $CONF" >&2; exit 1; fi
# shellcheck disable=SC1090
source "$CONF"
eval "$OVERRIDES"
: "${REDIS_HOST:?} ${REDIS_PORT:?} ${REDIS_SSH:?} ${REDIS_DATA_DIR:?} ${REDIS_WORK_DIR:?}"
: "${LOADGEN:?} ${OUT_DIR:?} ${DURATION:?} ${WARMUP:?} ${CONFIGS:?} ${CONCURRENCY:?} ${REPETITIONS:?}"
REDIS_SERVER="${REDIS_SERVER:-redis-server}"
REDIS_CLI="${REDIS_CLI:-redis-cli}"
SEED="${SEED:-42}"
PAUSE_BETWEEN="${PAUSE_BETWEEN:-30}"
MIN_FREE_GB="${MIN_FREE_GB:-10}"
ONLY="${ONLY:-}"
DRY_RUN="${DRY_RUN:-0}"

# Safety: the script wipes the data folder, so only paths containing "redis-bench" are accepted.
if [[ "$REDIS_DATA_DIR" != *redis-bench* || "$REDIS_DATA_DIR" != /* ]]; then
    echo "REDIS_DATA_DIR must be an absolute path containing 'redis-bench' (it is wiped before each run)" >&2
    exit 1
fi

mkdir -p "$OUT_DIR"
LOG="$OUT_DIR/experiment.log"
log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" | tee -a "$LOG"; }

# remote runs a command on the Redis machine (over SSH, or right here if REDIS_SSH=local).
# -n and < /dev/null: the remote command must NOT read stdin. Otherwise ssh would consume
# the remaining lines of plan.txt that the main loop is reading, and the script would stop early.
remote() {
    if [[ "$REDIS_SSH" == local ]]; then
        bash -c "$1" < /dev/null
    else
        ssh -n -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=30 "$REDIS_SSH" "$1"
    fi
}

have_local() { command -v "$1" >/dev/null 2>&1; }

# ---------- run order ----------
# Each round (repetition) runs all 12 combinations, in a different shuffled order.
# The order is saved to plan.txt the first time, so a restart keeps the same order.
PLAN="$OUT_DIR/plan.txt"
if [[ ! -f "$PLAN" ]]; then
    for rep in $(seq 1 "$REPETITIONS"); do
        for c in $CONFIGS; do for n in $CONCURRENCY; do echo "$rep $c $n"; done; done |
            awk -v seed=$((SEED + rep)) 'BEGIN{srand(seed)} {print rand() "\t" $0}' | sort -n | cut -f2
    done > "$PLAN"
fi

if [[ "$DRY_RUN" == 1 ]]; then
    echo "plan ($PLAN):"; nl -w2 -s'. ' "$PLAN"; exit 0
fi

# Redis arguments for each mode. RDB is off (--save "") in all 4 modes.
redis_mode_args() {
    case "$1" in
        C1) echo "--appendonly no" ;;
        C2) echo "--appendonly yes --appendfsync always" ;;
        C3) echo "--appendonly yes --appendfsync everysec" ;;
        C4) echo "--appendonly yes --appendfsync no" ;;
        *) echo "unknown config $1" >&2; return 1 ;;
    esac
}

stop_redis() {
    remote "$REDIS_CLI -p $REDIS_PORT shutdown nosave >/dev/null 2>&1; \
        for i in \$(seq 1 30); do $REDIS_CLI -p $REDIS_PORT ping >/dev/null 2>&1 || exit 0; sleep 1; done; \
        echo 'redis did not stop' >&2; exit 1"
}

# start_redis CONFIG PREFIX: start a fresh, clean Redis in mode CONFIG.
start_redis() {
    local args; args=$(redis_mode_args "$1") || return 1
    remote "set -e; mkdir -p '$REDIS_DATA_DIR' '$REDIS_WORK_DIR'; \
        find '$REDIS_DATA_DIR' -mindepth 1 -delete; \
        $REDIS_SERVER --port $REDIS_PORT --bind 0.0.0.0 --protected-mode no \
            --dir '$REDIS_DATA_DIR' --save '' $args \
            --daemonize yes --logfile '$REDIS_WORK_DIR/$2_redis.log' --pidfile '$REDIS_WORK_DIR/redis.pid'; \
        for i in \$(seq 1 30); do $REDIS_CLI -p $REDIS_PORT ping 2>/dev/null | grep -q PONG && exit 0; sleep 1; done; \
        echo 'redis did not start' >&2; exit 1"
}

# Start/stop vmstat and iostat. -t: every line has a timestamp, to match it with the CSV.
LOCAL_PIDS=()
start_monitors() {
    local p="$1"
    LOCAL_PIDS=()
    if have_local vmstat; then
        vmstat -t 1 > "$OUT_DIR/$p/${p}_vmstat_loadgen.txt" 2>&1 & LOCAL_PIDS+=($!)
    else log "warning: vmstat not installed on load generator"; fi
    if have_local iostat; then
        iostat -x -t 1 > "$OUT_DIR/$p/${p}_iostat_loadgen.txt" 2>&1 & LOCAL_PIDS+=($!)
    else log "warning: iostat not installed on load generator (apt install sysstat)"; fi
    remote "cd '$REDIS_WORK_DIR'; rm -f mon_*; \
        if command -v vmstat >/dev/null; then nohup vmstat -t 1 > mon_vmstat.txt 2>&1 < /dev/null & echo \$! > mon_vmstat.pid; \
        else echo 'warning: vmstat not installed on redis host' >&2; fi; \
        if command -v iostat >/dev/null; then nohup iostat -x -t 1 > mon_iostat.txt 2>&1 < /dev/null & echo \$! > mon_iostat.pid; \
        else echo 'warning: iostat not installed on redis host (apt install sysstat)' >&2; fi" 2>&1 | tee -a "$LOG"
}

stop_monitors() {
    local p="$1"
    for pid in "${LOCAL_PIDS[@]}"; do kill "$pid" 2>/dev/null; done
    wait "${LOCAL_PIDS[@]}" 2>/dev/null
    LOCAL_PIDS=()
    remote "cd '$REDIS_WORK_DIR' && for f in mon_*.pid; do [ -f \"\$f\" ] && kill \$(cat \"\$f\") 2>/dev/null; rm -f \"\$f\"; done; true"
    remote "cat '$REDIS_WORK_DIR/mon_vmstat.txt' 2>/dev/null" > "$OUT_DIR/$p/${p}_vmstat_redis.txt"
    remote "cat '$REDIS_WORK_DIR/mon_iostat.txt' 2>/dev/null" > "$OUT_DIR/$p/${p}_iostat_redis.txt"
}

# Ctrl-C or error: stop the measurement processes before exiting.
CURRENT=""
LOADGEN_PID=""
cleanup() {
    if [[ -n "$LOADGEN_PID" ]]; then kill "$LOADGEN_PID" 2>/dev/null; wait "$LOADGEN_PID" 2>/dev/null; fi
    if [[ -n "$CURRENT" ]]; then log "interrupted during $CURRENT (its files stay incomplete and are moved away on the next start)"; stop_monitors "$CURRENT"; fi
    exit 130
}
trap cleanup INT TERM

# Record info about both machines and the clock offset between them.
record_hosts() {
    local f="$OUT_DIR/hosts_$(date -u +%Y%m%dT%H%M%SZ).txt"
    {
        echo "== load generator"; uname -a; nproc; free -m 2>/dev/null; df -h "$OUT_DIR"
        "$LOADGEN" -h 2>&1 | head -1 || true
        echo "== redis host"
        remote "uname -a; nproc; free -m 2>/dev/null; df -h '$REDIS_DATA_DIR' 2>/dev/null || df -h /; $REDIS_SERVER --version"
        echo "== clock check (load generator before / redis / load generator after, seconds)"
        local a b c
        a=$(date +%s.%N); b=$(remote "date +%s.%N"); c=$(date +%s.%N)
        echo "$a $b $c"
        awk -v a="$a" -v b="$b" -v c="$c" 'BEGIN{printf "estimated offset redis - loadgen: %.3f ms (round trip %.3f ms)\n", (b-(a+c)/2)*1000, (c-a)*1000}'
        echo "== chrony"
        chronyc tracking 2>/dev/null || echo "chronyc not available on load generator"
        remote "chronyc tracking 2>/dev/null || echo 'chronyc not available on redis host'"
    } > "$f" 2>&1
    log "host info and clock check written to $f"
    grep 'estimated offset' "$f" | tee -a "$LOG"
}

# ---------- one run ----------
# run_one REP CONFIG CONCURRENCY. Returns 0 on success.
run_one() {
    local rep="$1" cfg="$2" n="$3"
    local label="${cfg}_c${n}" p="${cfg}_c${n}_run${rep}"

    # An earlier attempt was incomplete (folder exists but no summary.json): move the whole folder away and run again.
    if [[ -d "$OUT_DIR/$p" ]]; then
        local dst; dst="$OUT_DIR/failed/$(date -u +%Y%m%dT%H%M%SZ)_$p"
        mkdir -p "$OUT_DIR/failed" && mv "$OUT_DIR/$p" "$dst"
        log "moved incomplete run folder $OUT_DIR/$p to $dst"
    fi

    local free_gb; free_gb=$(df -Pk "$OUT_DIR" | awk 'NR==2{print int($4/1024/1024)}')
    if (( free_gb < MIN_FREE_GB )); then
        log "STOP: only ${free_gb} GB free on load generator (MIN_FREE_GB=$MIN_FREE_GB)"; return 2
    fi

    log "=== $p: restart redis ($cfg)"
    stop_redis || { log "ERROR $p: could not stop redis"; return 1; }
    start_redis "$cfg" "$p" || { log "ERROR $p: could not start redis"; return 1; }

    mkdir -p "$OUT_DIR/$p" # one folder per run, e.g. results/C3_c20_run1/
    CURRENT="$p"
    start_monitors "$p"
    sleep 2 # so vmstat/iostat have a few lines before the load starts

    log "=== $p: loadgen -concurrency $n -warmup $WARMUP -duration $DURATION"
    # Run in the background and "wait", so Ctrl-C is handled at once (cleanup stops loadgen and vmstat/iostat).
    "$LOADGEN" -addr "$REDIS_HOST:$REDIS_PORT" -concurrency "$n" \
        -duration "$DURATION" -warmup "$WARMUP" \
        -label "$label" -run "$rep" -out "$OUT_DIR/$p" > "$OUT_DIR/$p/${p}_loadgen.log" 2>&1 < /dev/null &
    LOADGEN_PID=$!
    wait "$LOADGEN_PID"
    local status=$?
    LOADGEN_PID=""

    sleep 2
    stop_monitors "$p"
    CURRENT=""
    remote "cat '$REDIS_WORK_DIR/${p}_redis.log'" > "$OUT_DIR/$p/${p}_redis.log" 2>&1

    if (( status != 0 )) || [[ ! -f "$OUT_DIR/$p/${p}_summary.json" ]]; then
        log "ERROR $p: loadgen exit status $status, see $OUT_DIR/$p/${p}_loadgen.log"
        tail -3 "$OUT_DIR/$p/${p}_loadgen.log" | tee -a "$LOG"
        return 1
    fi
    log "=== $p: done. $(grep -E '^ops=' "$OUT_DIR/$p/${p}_loadgen.log")"
    return 0
}

# ---------- main loop ----------
log "start: config=$CONF duration=$DURATION warmup=$WARMUP out=$OUT_DIR only='${ONLY}'"
if [[ ! -x "$LOADGEN" ]]; then log "ERROR: loadgen binary not found or not executable: $LOADGEN"; exit 1; fi
remote "true" || { log "ERROR: cannot reach redis host via '$REDIS_SSH'"; exit 1; }
record_hosts

total=0; done_before=0; ok=0; failed=()
# plan.txt is read through "channel" (file descriptor) 3, not stdin, so no command inside
# the loop can accidentally read its lines.
while read -r rep cfg n <&3; do
    p="${cfg}_c${n}_run${rep}"
    if [[ -n "$ONLY" && " $ONLY " != *" ${cfg}_c${n} "* && " $ONLY " != *" $p "* ]]; then continue; fi
    total=$((total + 1))
    if [[ -f "$OUT_DIR/$p/${p}_summary.json" ]]; then
        done_before=$((done_before + 1)); continue # already finished earlier
    fi
    run_one "$rep" "$cfg" "$n"
    case $? in
        0) ok=$((ok + 1)) ;;
        2) failed+=("$p"); break ;;
        *) failed+=("$p") ;;
    esac
    sleep "$PAUSE_BETWEEN"
done 3< "$PLAN"

stop_redis >/dev/null 2>&1
# Cross-check: the loop must have reached every selected line of plan.txt.
expected=0
while read -r rep cfg n; do
    p="${cfg}_c${n}_run${rep}"
    if [[ -n "$ONLY" && " $ONLY " != *" ${cfg}_c${n} "* && " $ONLY " != *" $p "* ]]; then continue; fi
    expected=$((expected + 1))
done < "$PLAN"
if (( total != expected )) && (( ${#failed[@]} == 0 )); then
    log "WARNING: only $total of $expected selected runs were reached"
    failed+=("not-reached")
fi
log "finished: $total runs selected, $done_before already done before, $ok done now, ${#failed[@]} failed: ${failed[*]:-none}"
(( ${#failed[@]} == 0 ))
