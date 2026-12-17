#!/usr/bin/env python3
"""Compare ready-queue priorities on the same batch of tiled factorizations."""
import argparse
import csv
import datetime
import math
import os
from pathlib import Path
import platform
import random
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
EXE = ROOT / "benchmarks/build/cholesky/cholesky_dag"
CASES = {"mixed": [128] * 12 + [256] * 3 + [384], "uniform": [128] * 16}
MODES = {
    "fifo": ("fifo", "flops"),
    "length": ("path_length", "flops"),
    "type": ("path_cost", "type"),
    "size": ("path_cost", "size"),
    "flops": ("path_cost", "flops"),
}
ENV = dict(ABT_WS_SCHEDULER="new", WS_COST="off", WS_STATS="",
           OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", VECLIB_MAXIMUM_THREADS="1",
           CHOLESKY_DAG_PROFILE="0", LC_ALL="C")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--es", nargs="+", type=int, default=[4, 8])
    parser.add_argument("--tiles", nargs="+", type=int, default=[4, 6],
                        help="Number of blocks per side, not block size")
    parser.add_argument("--case", choices=["both", *CASES], default="both")
    parser.add_argument("--passes", type=int, default=10, help="Timed passes after warmup")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--spawn", choices=["locked", "unlocked"], default="locked")
    parser.add_argument("--timeout", type=int, default=120, help="Seconds per child process")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--out", type=Path, help="New results directory")
    args = parser.parse_args()
    if min(args.es + args.tiles + [args.passes, args.timeout]) < 1:
        parser.error("ES, tiles, passes and timeout must be positive")
    for group in (args.es, args.tiles):
        if len(set(group)) != len(group):
            parser.error("Repeated ES or tile counts would overwrite logs")
    return args


def parse_log(text, tiles, count):
    if "Validation succeeded." not in text.splitlines():
        raise ValueError("Missing validation")
    fields = dict(line.split(": ", 1) for line in text.splitlines() if ": " in line)
    n = int(fields["Tasks"])
    if int(fields["Matrices"]) != count or n != count * tiles * (tiles + 1) * (tiles + 2) // 6:
        raise ValueError("Wrong number of matrices or tasks")
    elapsed = float(fields["DAG execute (s)"])
    build = float(fields["DAG build (s)"])
    residual = float(fields["Relative residual"])
    if not (0 < elapsed < math.inf and 0 <= build < math.inf and 0 <= residual <= 1e-10):
        raise ValueError("Invalid timing or residual")
    return n, elapsed, build, residual


def execute(command, log, env, timeout, tiles, count):
    with log.open("w") as stream:
        result = subprocess.run(command, env=env, stdout=stream, stderr=subprocess.STDOUT,
                                timeout=timeout)
    if result.returncode:
        raise ValueError(f"Exit code {result.returncode}")
    return parse_log(log.read_text(), tiles, count)


def paired(times, baseline):
    values = times[baseline]
    med = statistics.median(values)
    mad = statistics.median(abs(x - med) for x in values)
    savings = [100 * (1 - y / x) for x, y in zip(values, times["flops"])]
    return med, mad, statistics.median(savings), sum(x > 0 for x in savings)


def run_series(args, case, tiles, es, out, env, raw, summary):
    times = {key: [] for key in MODES}
    modes = list(MODES)
    prefix = f"{case}_t{tiles}_es{es}_{args.spawn}"
    for i in range(args.passes + 1):
        seed = args.seed + i
        blocks = CASES[case].copy()
        random.Random(seed).shuffle(blocks)
        # Each policy gets the same permutation. Rotate to balance run order.
        start = (i - 1) % len(modes)
        for key in modes[start:] + modes[:start]:
            policy, model = MODES[key]
            command = [str(EXE), "--batch", str(tiles), str(es), policy, model, *map(str, blocks)]
            log = out / "logs" / f"{prefix}_r{i}_{key}.txt"
            row = [case, tiles, es, args.spawn, i, seed, key, policy, model, " ".join(map(str, blocks))]
            try:
                metrics = execute(command, log, env, args.timeout, tiles, len(blocks))
            except (OSError, KeyError, ValueError, subprocess.TimeoutExpired) as exc:
                status = "TIMEOUT" if isinstance(exc, subprocess.TimeoutExpired) else "FAILED"
                raw.writerow(row + [""] * 4 + [status])
                raise SystemExit(f"{status}: {exc}. See {log}") from exc
            raw.writerow(row + list(metrics) + ["OK" if i else "WARMUP"])
            if i:
                times[key].append(metrics[1])
        print(f"{prefix} {i}/{args.passes}", flush=True)

    for key in modes:
        med, mad, gain, wins = paired(times, key)
        summary.writerow([case, tiles, es, args.spawn, args.passes, key, med, mad, gain, wins])
        if key != "flops":
            print(f"  flops vs {key:<6} {gain:+.2f}% time saved, {wins}/{args.passes} wins")


def main():
    args = parse_args()
    env = dict(os.environ, **ENV, CHOLESKY_DAG_SPAWN=args.spawn)
    if not args.skip_build:
        build_env = dict(env, SKIP_BUILD="0", CHOLESKY_N="256", CHOLESKY_TILES="64",
                         THREADS="1", PASSES="1", RUN_TIMEOUT="0", CHOLESKY_DAG_SPAWN_MODES=args.spawn)
        subprocess.run(["bash", str(ROOT / "scripts/run_cholesky.sh"), "--build-only"],
                       cwd=ROOT, env=build_env, check=True)
    if not EXE.is_file():
        raise SystemExit(f"Missing executable: {EXE}")
    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    out = args.out or ROOT / "tests_results/cholesky_batch" / stamp
    out.mkdir(parents=True, exist_ok=False)
    (out / "logs").mkdir()
    print(out.resolve(), flush=True)
    with (out / "environment.txt").open("w") as file:
        print(platform.platform(), sys.version, args, sep="\n", file=file)
        if hasattr(os, "sched_getaffinity"):
            print("Allowed CPUs", sorted(os.sched_getaffinity(0)), file=file)
        for key in [*ENV, "ABT_SET_AFFINITY", "CHOLESKY_DAG_SPAWN", "ARGOBOTS_INSTALL_DIR",
                    "CC", "CXX"]:
            print(f"{key}={env.get(key, 'unset')}", file=file)
    with (out / "runs.csv").open("w", newline="", buffering=1) as runs, \
         (out / "summary.csv").open("w", newline="", buffering=1) as results:
        raw = csv.writer(runs)
        summary = csv.writer(results)
        head = ["case", "tiles", "es", "spawn"]
        raw.writerow(head + ["pass", "seed", "mode", "policy", "model", "blocks", "tasks",
                             "execute_s", "build_s", "max_residual", "status"])
        summary.writerow(head + ["passes", "mode", "median_s", "mad_s",
                                 "median_paired_saving_flops_pct", "flops_faster_pairs"])
        for tiles in args.tiles:
            for es in args.es:
                for case in CASES:
                    if args.case in ("both", case):
                        run_series(args, case, tiles, es, out, env, raw, summary)
    print(out / "summary.csv")


if __name__ == "__main__":
    main()
