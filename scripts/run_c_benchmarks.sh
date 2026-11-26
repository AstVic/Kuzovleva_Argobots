#!/bin/bash
# Сравнение планировщиков на C-программах из benchmarks/: NPB CG, NPB BT-MZ
# и синтетическая нагрузка hetero (параметры - переменные HETERO_*, см. hetero.c).
# Режимы запускаются по кругу PASSES раз со сдвигом порядка,
# каждый запуск проверяется встроенной верификацией программы.
#
# Переменные окружения:
#   PROGRAMS  - cg bt-mz hetero
#   MODES     - seq omp bolt llvm default randws randws_fifo old new; вариант режима -
#               метка:режим:ПЕРЕМЕННАЯ=значение,..., например omp_dyn:omp:OMP_SCHEDULE=dynamic
#               Дополнительно: llvm_tls (LLVM OpenMP с threadprivate в TLS), omptask, llvmtask,
#               bolttask (версия ws, API на задачах OpenMP: libgomp, LLVM OpenMP, BOLT).
#               Для bt-mz режимы omp, llvm, bolt, llvm_tls без своих переменных запускаются
#               плоско (min(P, число зон) внешних потоков по одному внутреннему), а
#               omp_nested, llvm_nested, bolt_nested, llvm_tls_nested разворачиваются
#               во все разбиения a x b = P с b = 2, 3, 4 и a не больше числа зон.
#   THREADS   - число потоков или список чисел, например "1 2 4 8 12 16 18"
#               (по умолчанию все ядра); seq запускается только при первом из них
#   PIN       - 1: каждый запуск привязывается taskset к P разным физическим ядрам
#   CG_CLASS, BT_CLASS - класс задач NPB (S W A B C)
#   PASSES    - число проходов по всем режимам
#   OUT_DIR   - каталог результатов (по умолчанию новый в tests_results/c_benchmarks);
#               если в нём уже есть runs.csv, строки дописываются
#   SKIP_BUILD - 1: не пересобирать программы
set -euo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD="$REPO_ROOT/benchmarks/build"

detect_cpus() {
    if command -v sysctl >/dev/null 2>&1 && sysctl -n hw.ncpu >/dev/null 2>&1; then
        sysctl -n hw.ncpu
    else
        nproc
    fi
}

PROGRAMS="${PROGRAMS:-cg bt-mz}"
MODES="${MODES:-seq omp randws old new}"
THREADS="${THREADS:-$(detect_cpus)}"
CG_CLASS="${CG_CLASS:-B}"
BT_CLASS="${BT_CLASS:-A}"
PASSES="${PASSES:-3}"
PIN="${PIN:-0}"
RUN_TIMEOUT="${RUN_TIMEOUT:-0}"
RUN_LIMIT=()
if [ "$RUN_TIMEOUT" != "0" ]; then
    if ! command -v timeout >/dev/null 2>&1; then
        echo "RUN_TIMEOUT задан, но timeout не найден" >&2
        exit 1
    fi
    RUN_LIMIT=(timeout -k 10s "$RUN_TIMEOUT")
fi

if [ "${SKIP_BUILD:-0}" != "1" ]; then
    CG_CLASSES="$CG_CLASS" BT_CLASSES="$BT_CLASS" "$REPO_ROOT/benchmarks/build.sh"
fi

OUT="${OUT_DIR:-$REPO_ROOT/tests_results/c_benchmarks/$(date -u +%Y%m%d_%H%M%S)}"
mkdir -p "$OUT/logs"
RUNS_CSV="$OUT/runs.csv"

physical_cpu_list() {
    local p="$1"
    if ! command -v lscpu >/dev/null 2>&1; then return; fi
    lscpu -p=CPU,CORE,SOCKET 2>/dev/null | grep -v '^#' | sort -t, -k3,3n -k2,2n -k1,1n \
        | awk -F, '!seen[$3 "," $2]++ {print $1}' | head -n "$p" | paste -sd, -
}

read -r -a THREAD_LIST <<< "$THREADS"
FIRST_P="${THREAD_LIST[0]}"
if [ "$PIN" = "1" ]; then
    if ! command -v taskset >/dev/null 2>&1; then
        echo "PIN=1, но taskset не найден" >&2
        exit 1
    fi
    for p in "${THREAD_LIST[@]}"; do
        list="$(physical_cpu_list "$p")"
        if [ "$(echo "$list" | tr ',' '\n' | grep -c .)" != "$p" ]; then
            echo "PIN=1: на машине меньше $p физических ядер" >&2
            exit 1
        fi
    done
fi

{
    echo "date: $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
    echo "host: $(uname -srm)"
    if command -v sysctl >/dev/null 2>&1 && sysctl -n hw.ncpu >/dev/null 2>&1; then
        echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo n/a)"
        echo "power: $(pmset -g batt 2>/dev/null | head -1)"
    else
        echo "cpu: $(lscpu 2>/dev/null | awk -F: '/^Model name/{sub(/^ +/, "", $2); print $2; exit}')"
        echo "cores: $(nproc)"
        lscpu 2>/dev/null | grep -E '^(Socket\(s\)|Core\(s\) per socket|Thread\(s\) per core|NUMA node\(s\)|NUMA node[0-9]+ CPU\(s\))' | sed 's/^/lscpu: /'
        if command -v numactl >/dev/null 2>&1; then
            numactl -H 2>/dev/null | grep -E '^(available|node [0-9]+ (cpus|size))' | sed 's/^/numa: /'
        fi
        echo "governor: $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo n/a)"
        echo "smt: $(cat /sys/devices/system/cpu/smt/control 2>/dev/null || echo n/a)"
    fi
    echo "ABT_SET_AFFINITY: ${ABT_SET_AFFINITY:-unset}"
    echo "BOLT ABT_THREAD_STACKSIZE: ${ABT_THREAD_STACKSIZE:-1048576}"
    echo "RUN_TIMEOUT: $RUN_TIMEOUT"
    echo "OMP: OMP_PROC_BIND=${OMP_PROC_BIND:-unset} OMP_PLACES=${OMP_PLACES:-unset} OMP_WAIT_POLICY=${OMP_WAIT_POLICY:-unset}"
    echo "compiler: $(${CC:-cc} --version 2>/dev/null | head -1)"
    echo "clang: $(${CLANG:-clang} --version 2>/dev/null | head -1)"
    echo "git: $(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO_ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || echo n/a)"
    echo "params: PROGRAMS='$PROGRAMS' MODES='$MODES' THREADS='$THREADS' PIN=$PIN CG_CLASS=$CG_CLASS BT_CLASS=$BT_CLASS PASSES=$PASSES"
    echo "hetero: HETERO_TASKS=${HETERO_TASKS:-64} HETERO_ROUNDS=${HETERO_ROUNDS:-20} HETERO_SPREAD=${HETERO_SPREAD:-100} HETERO_NOISE=${HETERO_NOISE:-0} HETERO_UNIT=${HETERO_UNIT:-50000} HETERO_SEED=${HETERO_SEED:-1}"
    if [ "$PIN" = "1" ]; then
        for p in "${THREAD_LIST[@]}"; do echo "pin P=$p: cpus $(physical_cpu_list "$p")"; done
    fi
    echo
} | tee -a "$OUT/environment.txt"
if [ ! -f "$RUNS_CSV" ]; then
    echo "program,class,mode,threads,pass,seconds,status,variant,config,cpus" > "$RUNS_CSV"
fi

spec_label() { echo "${1%%:*}"; }
spec_mode() {
    local rest="${1#*:}"
    if [ "$rest" = "$1" ]; then echo "$1"; else echo "${rest%%:*}"; fi
}
spec_env() {
    local rest="${1#*:}"
    if [ "$rest" = "$1" ]; then return; fi
    rest="${rest#*:}"
    if [ "$rest" = "${1#*:}" ]; then return; fi
    echo "$rest" | tr ',' ' '
}

variant_of() {
    case "$1" in
        seq|omp|bolt|llvm|llvm_tls|omptask|llvmtask|bolttask) echo "$1" ;;
        *) echo ws ;;
    esac
}

is_pragma_omp() {
    case "$1" in omp|bolt|llvm|llvm_tls) return 0 ;; *) return 1 ;; esac
}

binary_for() {
    local program="$1" variant
    variant="$(variant_of "$2")"
    case "$program" in
        cg) echo "$BUILD/cg/$CG_CLASS/cg.$variant" ;;
        bt-mz) echo "$BUILD/bt-mz/$BT_CLASS/bt-mz.$variant" ;;
        hetero) echo "$BUILD/hetero/hetero.$variant" ;;
    esac
}

class_for() {
    case "$1" in
        cg) echo "$CG_CLASS" ;;
        bt-mz) echo "$BT_CLASS" ;;
        hetero) echo "t${HETERO_TASKS:-64}s${HETERO_SPREAD:-100}n${HETERO_NOISE:-0}" ;;
        *) echo "-" ;;
    esac
}

bt_zones() {
    local h="$BUILD/bt-mz/$BT_CLASS/npbparams.h" x y
    x=$(awk '/define[ \t]+X_ZONES/{print $3}' "$h")
    y=$(awk '/define[ \t]+Y_ZONES/{print $3}' "$h")
    echo $((x * y))
}

expand_specs() {
    local program="$1" p="$2" spec mode label rt zones b a
    zones=0
    if [ "$program" = "bt-mz" ]; then zones="$(bt_zones)"; fi
    for spec in $MODES; do
        mode="$(spec_mode "$spec")"
        label="$(spec_label "$spec")"
        if [ "$mode" = "seq" ]; then
            if [ "$p" = "$FIRST_P" ]; then echo "$spec"; fi
            continue
        fi
        case "$spec" in
            omp_nested|llvm_nested|bolt_nested|llvm_tls_nested)
                if [ "$program" != "bt-mz" ]; then continue; fi
                rt="${spec%_nested}"
                for b in 2 3 4; do
                    if [ $((p % b)) -ne 0 ]; then continue; fi
                    a=$((p / b))
                    if [ "$a" -lt 2 ] || [ "$a" -gt "$zones" ]; then continue; fi
                    echo "${rt}_${a}x${b}:${rt}:OMP_NUM_THREADS=$a,OMP_NUM_THREADS2=$b"
                done
                continue
                ;;
        esac
        if [ "$program" = "bt-mz" ] && is_pragma_omp "$mode" && [ "$label" = "$spec" ]; then
            a=$p
            if [ "$a" -gt "$zones" ]; then a=$zones; fi
            echo "$spec:$mode:OMP_NUM_THREADS=$a,OMP_NUM_THREADS2=1"
            continue
        fi
        echo "$spec"
    done
}

run_one() {
    local program="$1" spec="$2" pass="$3" p="$4"
    local label mode bin log stats envs=() seconds status variant config cpus="-" outer inner v
    local prefix=() exit_code=0
    label=$(spec_label "$spec")
    mode=$(spec_mode "$spec")
    variant=$(variant_of "$mode")
    bin=$(binary_for "$program" "$mode")
    log="$OUT/logs/${program}_$(class_for "$program")_${label}_t${p}_p${pass}.txt"
    stats="$OUT/logs/${program}_$(class_for "$program")_${label}_t${p}_p${pass}.stats"
    case "$mode" in
        seq) ;;
        omp|llvm|llvm_tls|omptask|llvmtask) envs=(OMP_NUM_THREADS="$p") ;;
        bolt|bolttask) envs=(OMP_NUM_THREADS="$p" KMP_ABT_NUM_ESS="$p"
                            ABT_THREAD_STACKSIZE="${ABT_THREAD_STACKSIZE:-1048576}") ;;
        *) envs=(ABT_WS_SCHEDULER="$mode" WS_NUM_THREADS="$p" WS_STATS="$stats") ;;
    esac
    for v in $(spec_env "$spec"); do envs+=("$v"); done
    config="$p"
    if [ "$mode" = "seq" ]; then config=1; fi
    if [ "$program" = "bt-mz" ] && is_pragma_omp "$mode"; then
        outer=$p
        inner=1
        for v in "${envs[@]}"; do
            case "$v" in
                OMP_NUM_THREADS=*) outer="${v#*=}" ;;
                OMP_NUM_THREADS2=*) inner="${v#*=}" ;;
            esac
        done
        config="${outer}x${inner}"
    fi
    if [ "$PIN" = "1" ]; then
        cpus="$(physical_cpu_list "$p")"
        if [ "$mode" = "seq" ]; then cpus="$(physical_cpu_list 1)"; fi
        prefix=(taskset -c "$cpus")
        cpus="$(echo "$cpus" | tr ',' '+')"
    fi
    if [ ! -x "$bin" ]; then
        echo "$program,$(class_for "$program"),$label,$p,$pass,,MISSING,$variant,$config,$cpus" >> "$RUNS_CSV"
        return
    fi
    if (cd "$OUT" && env ${envs[@]+"${envs[@]}"} ${RUN_LIMIT[@]+"${RUN_LIMIT[@]}"} ${prefix[@]+"${prefix[@]}"} "$bin") > "$log" 2>&1; then
        status=OK
    else
        exit_code=$?
        status=FAILED
        echo "exit_code=$exit_code" >> "$log"
    fi
    if ! grep -qiE "verification (being performed for class [A-Z] *)?successful|verification +successful|verification += +SUCCESSFUL|^ *VERIFICATION SUCCESSFUL" "$log"; then
        status=FAILED
    fi
    seconds=$(awk -F= '/Real time \(nanos\)/{gsub(/ /,"",$2); printf "%.6f", $2 / 1e9; exit}' "$log")
    if [ -z "$seconds" ] || awk -v s="$seconds" 'BEGIN{exit !(s > 86400)}'; then
        status=FAILED
    fi
    if [ "$RUN_TIMEOUT" != "0" ] && [ "$exit_code" = "124" ]; then
        status=TIMEOUT
    fi
    echo "$program,$(class_for "$program"),$label,$p,$pass,$seconds,$status,$variant,$config,$cpus" >> "$RUNS_CSV"
    printf "  P=%-3s %-3s %-10s %-16s %10s %s\n" "$p" "$pass" "$program" "$label" "${seconds:-?}" "$status"
}

for program in $PROGRAMS; do
    echo "== $program =="
    for p in "${THREAD_LIST[@]}"; do
        SPECS=()
        while IFS= read -r s; do
            if [ -n "$s" ]; then SPECS+=("$s"); fi
        done < <(expand_specs "$program" "$p")
        NM=${#SPECS[@]}
        if [ "$NM" -eq 0 ]; then continue; fi
        for pass in $(seq 1 "$PASSES"); do
            for k in $(seq 0 $((NM - 1))); do
                run_one "$program" "${SPECS[$(( (k + pass - 1) % NM ))]}" "$pass" "$p"
            done
        done
    done
done

echo
echo "Готово."
echo "  прогоны : $RUNS_CSV"
echo "  логи    : $OUT/logs"
