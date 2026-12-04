#!/bin/bash
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SCHED="$ROOT/workstealing_scheduler"
ABT="${ARGOBOTS_INSTALL_DIR:-$ROOT/third_party/argobots-prefix}"
if [ ! -f "$ABT/include/abt.h" ]; then
    ABT="${ARGOBOTS_INSTALL_DIR:-$HOME/local/argobots}"
fi
if [ ! -f "$ABT/include/abt.h" ]; then
    echo "Argobots не найден. Задайте ARGOBOTS_INSTALL_DIR." >&2
    exit 1
fi

if command -v nproc >/dev/null 2>&1; then
    workers="$(nproc)"
else
    workers="$(getconf _NPROCESSORS_ONLN)"
fi
THREADS="${THREADS:-$(printf '%s\n' 1 4 "$workers" | sort -nu | awk -v n="$workers" '$1<=n')}"
MODES="${MODES:-default randws randws_fifo old new}"
mkdir -p "$HERE/build"
"${CC:-cc}" -std=gnu11 -O2 -Wall -Wextra -I"$SCHED" -I"$ABT/include" \
    "$HERE/test_dag.c" "$SCHED/ws_dag.c" "$SCHED/ws_parallel.c" "$SCHED/ws_runtime.c" \
    "$SCHED/ws_task.c" "$SCHED/abt_workstealing_scheduler.c" \
    "$SCHED/abt_workstealing_scheduler_cost_aware.c" -L"$ABT/lib" "-Wl,-rpath,$ABT/lib" \
    -labt -lpthread -lm -o "$HERE/build/test_dag"
limit=()
if command -v timeout >/dev/null 2>&1; then
    limit=(timeout -k 5s "${RUN_TIMEOUT:-60}")
fi
for p in $THREADS; do
    for mode in $MODES; do
        printf 'DAG %s, ES=%s\n' "$mode" "$p"
        ABT_WS_SCHEDULER="$mode" WS_NUM_THREADS="$p" \
            ${limit[@]+"${limit[@]}"} "$HERE/build/test_dag"
    done
done
