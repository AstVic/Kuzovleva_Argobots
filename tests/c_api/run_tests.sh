#!/bin/bash
set -euo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SCHED="$REPO_ROOT/workstealing_scheduler"
BUILD="$SCRIPT_DIR/build"
RESULTS="$REPO_ROOT/tests_results/c_api"
CPUS="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"
THREADS="${THREADS:-$(printf '%s\n' 1 4 "$CPUS" | sort -nu | tr '\n' ' ')}"

resolve_argobots() {
    local candidates=()
    if [ -n "${ARGOBOTS_INSTALL_DIR:-}" ]; then
        candidates+=("$ARGOBOTS_INSTALL_DIR")
    fi
    candidates+=("$REPO_ROOT/third_party/argobots-prefix" "$HOME/local/argobots" \
                 "$HOME/argobots-install" "/usr/local" "/usr")
    for dir in "${candidates[@]}"; do
        if [ -f "$dir/include/abt.h" ] && [ -d "$dir/lib" ]; then
            ABT_DIR="$dir"
            return
        fi
    done
    echo "Argobots не найден. Задайте ARGOBOTS_INSTALL_DIR." >&2
    exit 1
}

resolve_argobots
mkdir -p "$BUILD" "$RESULTS"
gcc -O2 -Wall -Wextra -I"$SCHED" -I"$ABT_DIR/include" -o "$BUILD/test_c_api" \
    "$SCRIPT_DIR/test_c_api.c" "$SCHED/ws_parallel.c" "$SCHED/ws_runtime.c" "$SCHED/ws_task.c" \
    "$SCHED/abt_workstealing_scheduler.c" "$SCHED/abt_workstealing_scheduler_cost_aware.c" \
    -L"$ABT_DIR/lib" -Wl,-rpath,"$ABT_DIR/lib" -labt -lm -lpthread

status=0
run() {
    local label="$1" p="$2"
    shift 2
    local log="$RESULTS/${label}_p${p}.txt"
    if env WS_NUM_THREADS="$p" "$@" "$BUILD/test_c_api" > "$log" 2>&1; then
        printf "%-16s p=%-3s PASSED\n" "$label" "$p"
    else
        printf "%-16s p=%-3s FAILED\n" "$label" "$p"
        status=1
    fi
}

for p in $THREADS; do
    run default "$p" ABT_WS_SCHEDULER=default
    run randws "$p" ABT_WS_SCHEDULER=randws
    run old "$p" ABT_WS_SCHEDULER=old
    run new "$p" ABT_WS_SCHEDULER=new
    run new_iters "$p" ABT_WS_SCHEDULER=new WS_COST=iters
    run new_fixed "$p" ABT_WS_SCHEDULER=new WS_GRAIN=fixed
    run new_off "$p" ABT_WS_SCHEDULER=new WS_COST=off
    run new_nolpt "$p" ABT_WS_SCHEDULER=new WS_LPT=0
done

build_omp_backend_test() {
    local name="$1" compiler="$2" ompflags="$3" omplibs="$4" out="$BUILD/test_c_api_$1"
    # shellcheck disable=SC2086
    if $compiler -O2 -Wall -Wextra -I"$SCHED" -I"$ABT_DIR/include" -c "$SCRIPT_DIR/test_c_api.c" \
           -o "$BUILD/test_c_api_$name.o" &&
       $compiler -O2 -Wall -Wextra $ompflags -I"$SCHED" -c "$REPO_ROOT/omp_backend/ws_parallel_omp.c" \
           -o "$BUILD/ws_parallel_omp_$name.o" &&
       $compiler "$BUILD/test_c_api_$name.o" "$BUILD/ws_parallel_omp_$name.o" -o "$out" $omplibs; then
        echo "$out"
    fi
}

run_omp_backend() {
    local name="$1" bin="$2" p log
    [ -n "$bin" ] || { printf "%-16s пропущено (нет компилятора или библиотеки)\n" "omp_$name"; return; }
    for p in $THREADS; do
        log="$RESULTS/omp_${name}_p${p}.txt"
        if env OMP_NUM_THREADS="$p" KMP_ABT_NUM_ESS="$p" "$bin" > "$log" 2>&1; then
            printf "%-16s p=%-3s PASSED\n" "omp_$name" "$p"
        else
            printf "%-16s p=%-3s FAILED\n" "omp_$name" "$p"
            status=1
        fi
    done
}

CLANG="${CLANG:-$(command -v clang || true)}"
if [ "$(uname -s)" = "Darwin" ]; then
    LIBOMP="$(brew --prefix libomp 2>/dev/null || true)"
    if [ -n "$LIBOMP" ] && [ -d "$LIBOMP/lib" ]; then
        run_omp_backend libomp "$(build_omp_backend_test libomp cc "-Xpreprocessor -fopenmp -I$LIBOMP/include" \
            "-L$LIBOMP/lib -Wl,-rpath,$LIBOMP/lib -lomp")"
    fi
else
    run_omp_backend gomp "$(build_omp_backend_test gomp gcc -fopenmp -fopenmp)"
    for rt in llvm bolt; do
        dir="${LLVM_OMP_INSTALL_DIR:-$HOME/llvm-omp-install}"
        [ "$rt" = bolt ] && dir="${BOLT_INSTALL_DIR:-$HOME/bolt-install}"
        bin=""
        if [ -n "$CLANG" ] && [ -f "$dir/lib/libomp.so" ]; then
            bin="$(build_omp_backend_test "$rt" "$CLANG" "-fopenmp -fnoopenmp-use-tls -I$dir/include" \
                "-L$dir/lib -Wl,--disable-new-dtags,-rpath,$dir/lib -lomp")"
        fi
        run_omp_backend "$rt" "$bin"
    done
fi

echo "Результаты: $RESULTS"
exit $status
