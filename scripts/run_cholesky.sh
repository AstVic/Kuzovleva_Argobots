#!/bin/bash
set -euo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
SCHED="$ROOT/workstealing_scheduler"
BENCH="$ROOT/benchmarks/cholesky"
BUILD="$ROOT/benchmarks/build/cholesky"
SYSTEM="$(uname -s)"
N="${CHOLESKY_N:-1024}"
TILES="${CHOLESKY_TILES:-32 64 128}"
PASSES="${PASSES:-5}"
THREADS="${THREADS:-1 4 $(getconf _NPROCESSORS_ONLN)}"
CC="${CC:-cc}"
CXX="${CXX:-c++}"
POLICIES=(fifo path_length path_cost)
POSITIVE='^[1-9][0-9]{0,8}$'

if ! [[ "$N" =~ $POSITIVE && "$PASSES" =~ $POSITIVE ]]; then
    echo "CHOLESKY_N и PASSES должны быть положительными целыми числами." >&2
    exit 2
fi
read -r -a tile_list <<< "$TILES"
read -r -a worker_list <<< "$THREADS"
if [ "${#tile_list[@]}" -eq 0 ] || [ "${#worker_list[@]}" -eq 0 ]; then
    echo "Укажите хотя бы один размер блока и одно число ES." >&2
    exit 2
fi
for tile in "${tile_list[@]}"; do
    if ! [[ "$tile" =~ $POSITIVE ]] || ((N % tile)); then
        echo "Размер блока $tile должен делить CHOLESKY_N=$N." >&2
        exit 2
    fi
done
for p in "${worker_list[@]}"; do
    if ! [[ "$p" =~ $POSITIVE ]]; then
        echo "Недопустимое число ES: $p." >&2
        exit 2
    fi
done

ABT=""
candidates=("${ARGOBOTS_INSTALL_DIR:-}" "$ROOT/third_party/argobots-prefix"
            "$HOME/local/argobots" "$HOME/argobots-install" /usr/local /usr)
for prefix in "${candidates[@]}"; do
    if [ -n "$prefix" ] && [ -f "$prefix/include/abt.h" ] && [ -d "$prefix/lib" ]; then
        ABT="$prefix"
        break
    fi
done
if [ -z "$ABT" ]; then
    echo "Argobots не найден. Задайте ARGOBOTS_INSTALL_DIR." >&2
    exit 1
fi

if [ "${SKIP_BUILD:-0}" != 1 ]; then
    mkdir -p "$BUILD"
    blas_flags=()
    blas_libs=()
    case "$SYSTEM" in
        Darwin)
            blas_flags=(-DACCELERATE_NEW_LAPACK -I"$BENCH/macos")
            blas_libs=(-framework Accelerate)
            ;;
        Linux)
            if ! command -v pkg-config >/dev/null 2>&1 || ! pkg-config --exists openblas lapacke; then
                echo "Для сборки нужны пакеты OpenBLAS и LAPACKE с файлами pkg-config." >&2
                exit 1
            fi
            read -r -a blas_flags <<< "$(pkg-config --cflags openblas lapacke)"
            read -r -a blas_libs <<< "$(pkg-config --libs openblas lapacke)"
            ;;
        *) echo "Поддерживаются macOS и Linux." >&2; exit 1 ;;
    esac
    objects=()
    for part in ws_dag ws_parallel ws_runtime ws_task abt_workstealing_scheduler abt_workstealing_scheduler_cost_aware; do
        object="$BUILD/$part.o"
        "$CC" -std=gnu11 -O3 -ffp-contract=off -I"$ABT/include" \
            -c "$SCHED/$part.c" -o "$object"
        objects+=("$object")
    done
    "$CXX" -std=c++17 -O3 -include cstdio -I"$SCHED" -I"$BENCH/upstream" \
        ${blas_flags[@]+"${blas_flags[@]}"} "$BENCH/cholesky_dag.cpp" \
        "$BENCH/upstream/adapter_cblas_fp64.cpp" "$BENCH/upstream/tile_generation.cpp" \
        "$BENCH/upstream/validate.cpp" "${objects[@]}" \
        -L"$ABT/lib" "-Wl,-rpath,$ABT/lib" -labt -lpthread -lm "${blas_libs[@]}" \
        -o "$BUILD/cholesky_dag"
fi

OUT="${OUT_DIR:-$ROOT/tests_results/cholesky/$(date -u +%Y%m%d_%H%M%S)_$$}"
mkdir -p "$OUT/logs"
{
    uname -srm
    printf 'N=%s TILES=%s ES=%s PASSES=%s\n' "$N" "$TILES" "$THREADS" "$PASSES"
    printf 'Argobots=%s\n' "$ABT"
    "$CC" --version
    "$CXX" --version
} > "$OUT/environment.txt"
RESULTS="$OUT/runs.csv"
printf 'matrix,tile,threads,pass,policy,execute_s,build_s,residual,status\n' > "$RESULTS"
failures=0
for tile in "${tile_list[@]}"; do
    for p in "${worker_list[@]}"; do
        for ((pass=1; pass<=PASSES; ++pass)); do
            for ((offset=0; offset<${#POLICIES[@]}; ++offset)); do
                policy="${POLICIES[(offset + pass - 1) % ${#POLICIES[@]}]}"
                log="$OUT/logs/n${N}_b${tile}_es${p}_p${pass}_$policy.txt"
                status=FAILED
                execute="" build="" residual=""
                if env ABT_WS_SCHEDULER=new WS_COST=off WS_STATS= OPENBLAS_NUM_THREADS=1 \
                       OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 \
                       "$BUILD/cholesky_dag" "$N" "$tile" "$p" "$policy" > "$log" 2>&1 &&
                   grep -Fxq 'Validation succeeded.' "$log"; then
                    execute="$(awk -F': ' '/^DAG execute /{print $2}' "$log")"
                    build="$(awk -F': ' '/^DAG build /{print $2}' "$log")"
                    residual="$(awk -F': ' '/^Relative residual: /{print $2}' "$log")"
                    if [[ -n "$execute" && -n "$build" && -n "$residual" ]]; then status=OK; fi
                fi
                if [ "$status" != OK ]; then failures=$((failures+1)); fi
                printf '%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
                    "$N" "$tile" "$p" "$pass" "$policy" "$execute" "$build" "$residual" "$status" >> "$RESULTS"
                printf 'Блок %s, ES %s, проход %s, %-11s %s %s\n' \
                    "$tile" "$p" "$pass" "$policy" "$status" "$execute"
            done
        done
    done
done
printf 'Результаты: %s\n' "$RESULTS"
if [ "$failures" -gt 0 ]; then
    printf 'Неудачных запусков: %s\n' "$failures" >&2
    exit 1
fi
