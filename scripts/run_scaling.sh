#!/bin/bash
# Серия замеров масштабирования по числу потоков для CG, BT-MZ и hetero.
# Каждая программа запускается в трёх версиях: исходные прагмы OpenMP (libgomp, LLVM OpenMP,
# BOLT), та же версия, что для рантайма, с API на задачах OpenMP (omptask, llvmtask,
# bolttask) и версия на рантайме (randws, new и абляции). Запуски привязаны к P разным
# физическим ядрам (PIN=1), рядом пишется журнал нагрузки машины load.log.
#
# Использование: scripts/run_scaling.sh calib|night1|night2
#   calib  - 1 проход при P = 1 и 18: проверка сборки и верификации, времена для оценки
#   night1 - CG, hetero, BT-MZ класса A, проверка threadprivate (llvm_tls), абляции на 1 ES
#   night2 - BT-MZ класса B
# Переменные окружения:
#   THREAD_LIST       - числа потоков (по умолчанию "1 2 4 8 12 16 18"; для calib "1 18")
#   PASSES            - число проходов (по умолчанию 3; для calib 1)
#   BT_B_SLOW_THREADS - числа потоков для LLVM OpenMP и BOLT на прагмах в BT-MZ B
#                       (по умолчанию "1 4 18")
#   PIN               - 1 (по умолчанию): привязка к физическим ядрам
#   CG_CLASS, HETERO_ROUNDS - как в run_c_benchmarks.sh
#   BT_CLASS_1, BT_CLASS_2 - классы BT-MZ для night1 и night2 (по умолчанию A и B)
set -euo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
STAGE="${1:-}"

case "$STAGE" in
    calib)
        THREAD_LIST="${THREAD_LIST:-1 18}"
        PASSES="${PASSES:-1}"
        BT_B_SLOW_THREADS="${BT_B_SLOW_THREADS:-$THREAD_LIST}"
        ;;
    night1|night2)
        THREAD_LIST="${THREAD_LIST:-1 2 4 8 12 16 18}"
        PASSES="${PASSES:-3}"
        BT_B_SLOW_THREADS="${BT_B_SLOW_THREADS:-1 4 18}"
        ;;
    *)
        echo "Использование: $0 calib|night1|night2" >&2
        exit 1
        ;;
esac
PIN="${PIN:-1}"
export RUN_TIMEOUT="${RUN_TIMEOUT:-1800}"
CG_CLASS="${CG_CLASS:-B}"
BT_CLASS_1="${BT_CLASS_1:-A}"
BT_CLASS_2="${BT_CLASS_2:-B}"
MAX_P="${THREAD_LIST##* }"

CG_MODES="seq omp llvm bolt omptask llvmtask bolttask randws new"
CG_1ES_MODES="old new_fixed:new:WS_GRAIN=fixed new_iters:new:WS_COST=iters"
BT_MODES="seq omp omp_nested omptask llvmtask bolttask randws new new_nolpt:new:WS_LPT=0"
BT_SLOW_MODES="llvm llvm_nested bolt bolt_nested"
HET_MODES="seq omp llvm bolt omptask llvmtask bolttask randws new new_nolpt:new:WS_LPT=0 new_off:new:WS_COST=off"
HET_NOISE_MODES="seq omp omptask randws new new_nolpt:new:WS_LPT=0"
DIAG_MODES="llvm llvm_tls"

OUT="$REPO_ROOT/tests_results/scaling/${STAGE}_$(date -u +%Y%m%d_%H%M%S)"
mkdir -p "$OUT"

case "$STAGE" in
    night2) BT_CLASSES="$BT_CLASS_2" ;;
    night1) BT_CLASSES="$BT_CLASS_1" ;;
    *) BT_CLASSES="$BT_CLASS_1 $BT_CLASS_2" ;;
esac
CG_CLASSES="$CG_CLASS" BT_CLASSES="$BT_CLASSES" "$REPO_ROOT/benchmarks/build.sh" | tee "$OUT/build.log"

(
    while true; do
        echo "=== $(date -u '+%Y-%m-%d %H:%M:%S') load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || uptime)"
        ps -eo user,pid,pcpu,etime,comm --sort=-pcpu 2>/dev/null | head -8 || true
        sleep 30
    done
) > "$OUT/load.log" 2>&1 &
LOAD_PID=$!
trap 'kill "$LOAD_PID" 2>/dev/null || true' EXIT

run() {
    OUT_DIR="$OUT" SKIP_BUILD=1 PIN="$PIN" PASSES="$PASSES" CG_CLASS="$CG_CLASS" \
        "$SCRIPT_DIR/run_c_benchmarks.sh" 2>&1 | tee -a "$OUT/run.log"
}

run_cg() {
    PROGRAMS=cg MODES="$CG_MODES" THREADS="$THREAD_LIST" run
    PROGRAMS=cg MODES="$CG_1ES_MODES" THREADS=1 run
}

run_hetero() {
    local tasks noise
    for tasks in 36 72; do
        HETERO_TASKS=$tasks PROGRAMS=hetero MODES="$HET_MODES" THREADS="$THREAD_LIST" run
    done
    for noise in 0.5 2; do
        HETERO_TASKS=72 HETERO_NOISE=$noise PROGRAMS=hetero MODES="$HET_NOISE_MODES" THREADS="$MAX_P" run
    done
}

run_bt() {
    local class="$1" slow_threads="$2"
    BT_CLASS=$class PROGRAMS=bt-mz MODES="$BT_MODES" THREADS="$THREAD_LIST" run
    BT_CLASS=$class PROGRAMS=bt-mz MODES="$BT_SLOW_MODES" THREADS="$slow_threads" run
}

run_diag() {
    BT_CLASS=$BT_CLASS_1 PROGRAMS="bt-mz" MODES="$DIAG_MODES" THREADS="1 $MAX_P" run
    PROGRAMS=cg MODES="$DIAG_MODES" THREADS="1 $MAX_P" run
}

echo "stage=$STAGE THREAD_LIST='$THREAD_LIST' PASSES=$PASSES PIN=$PIN BT_B_SLOW_THREADS='$BT_B_SLOW_THREADS'" \
    | tee "$OUT/stage.txt"
case "$STAGE" in
    calib)
        run_cg
        run_hetero
        run_bt "$BT_CLASS_1" "$THREAD_LIST"
        run_bt "$BT_CLASS_2" "$BT_B_SLOW_THREADS"
        run_diag
        ;;
    night1)
        run_cg
        run_hetero
        run_bt "$BT_CLASS_1" "$THREAD_LIST"
        run_diag
        ;;
    night2)
        run_bt "$BT_CLASS_2" "$BT_B_SLOW_THREADS"
        ;;
esac

python3 "$SCRIPT_DIR/summarize_scaling.py" "$OUT" | tee "$OUT/summary.txt" || true
echo "Готово: $OUT"
