#!/usr/bin/env python3
"""Сводка серии замеров run_scaling.sh: медианы, разброс, ускорение относительно seq.

Использование:
  summarize_scaling.py КАТАЛОГ [КАТАЛОГ ...]   - таблицы по программам, отказы, разброс,
                                                 посторонняя нагрузка из load.log
  summarize_scaling.py --estimate КАТАЛОГ_CALIB - оценка длительности night1 и night2
                                                 по калибровочному прогону
Пишет summary.csv в первый каталог.
"""
import csv
import math
import os
import re
import statistics
import sys
from collections import defaultdict

RUNTIME = {
    "seq": "последовательная версия NPB / hetero",
    "omp": "libgomp (проект GNU, GCC 10.5); исходные прагмы OpenMP: разделение работы",
    "llvm": "LLVM OpenMP (проект LLVM, рантайм Intel, clang 18); исходные прагмы; "
            "threadprivate через вызовы рантайма",
    "llvm_tls": "LLVM OpenMP (clang 18); исходные прагмы; threadprivate в TLS потока ОС",
    "bolt": "BOLT (Argonne National Laboratory, OpenMP на ULT Argobots, clang 18); исходные прагмы",
    "omptask": "libgomp; версия на API рантайма, API реализован задачами OpenMP (omp task)",
    "llvmtask": "LLVM OpenMP; версия на API рантайма, задачи OpenMP",
    "bolttask": "BOLT; версия на API рантайма, задачи OpenMP",
    "randws": "Argobots (ANL), встроенный планировщик randws; версия на API рантайма: "
              "задачи-ULT, кража одной задачи у случайного ES",
    "old": "рантайм, режим old: кража половины очереди у первого непустого ES",
    "new": "рантайм, режим new: LPT, проба порции, кража до половины оценённой нагрузки",
}

PRAGMA = {"omp", "llvm", "llvm_tls", "bolt"}
NESTED = re.compile(r"^(omp|llvm|llvm_tls|bolt)_(\d+)x(\d+)$")


def read_runs(dirs):
    rows = []
    for d in dirs:
        path = os.path.join(d, "runs.csv")
        if not os.path.exists(path):
            continue
        with open(path) as f:
            for r in csv.DictReader(f):
                r["threads"] = int(r["threads"])
                rows.append(r)
    return rows


def describe(label, variant):
    base = label.split("_")[0] if variant == "ws" else variant
    if variant == "ws":
        text = RUNTIME.get(base, "рантайм, режим " + base)
        if "nolpt" in label:
            text += "; без LPT (WS_LPT=0)"
        if label.endswith("_off"):
            text += "; без оценок (WS_COST=off)"
        if "fixed" in label:
            text += "; без пробы порции (WS_GRAIN=fixed)"
        if "iters" in label:
            text += "; оценки в итерациях (WS_COST=iters)"
        return text
    return RUNTIME.get(variant, variant)


def group_key(r):
    m = NESTED.match(r["mode"])
    family = m.group(1) + "_nested" if m else r["mode"]
    return (r["program"], r["class"], family)


def summarize(dirs):
    rows = read_runs(dirs)
    ok = [r for r in rows if r["status"] == "OK" and r["seconds"]]
    bad = [r for r in rows if r["status"] != "OK"]
    cells = defaultdict(list)
    meta = {}
    for r in ok:
        k = (r["program"], r["class"], r["mode"], r["threads"])
        cells[k].append(float(r["seconds"]))
        meta[k] = (r["variant"], r["config"])
    seq = {}
    for (prog, cls, mode, p), v in cells.items():
        if mode == "seq":
            seq[(prog, cls)] = statistics.median(v)

    out_rows = []
    best = {}
    for k, v in sorted(cells.items()):
        prog, cls, mode, p = k
        med = statistics.median(v)
        spread = (max(v) - min(v)) / med * 100 if med > 0 else 0.0
        s = seq.get((prog, cls))
        speed = s / med if s else None
        variant, config = meta[k]
        out_rows.append([prog, cls, mode, variant, p, config, f"{med:.4f}", f"{spread:.1f}",
                         len(v), f"{speed:.3f}" if speed else ""])
        fam = group_key({"program": prog, "class": cls, "mode": mode})
        bk = fam + (p,)
        if bk not in best or med < best[bk][0]:
            best[bk] = (med, config, speed, spread, variant, mode)

    with open(os.path.join(dirs[0], "summary.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["program", "class", "mode", "variant", "threads", "config", "median_s",
                    "spread_pct", "n", "speedup"])
        w.writerows(out_rows)

    tables = defaultdict(lambda: defaultdict(dict))
    for (prog, cls, fam, p), (med, config, speed, spread, variant, mode) in best.items():
        tables[(prog, cls)][(fam, variant, mode)][p] = (med, config, speed, spread)
    for (prog, cls), fams in sorted(tables.items()):
        threads = sorted({p for d in fams.values() for p in d})
        print(f"\n## {prog} {cls}  (seq: {seq.get((prog, cls), float('nan')):.3f} с)")
        print("| вариант | что это | " + " | ".join(f"P={p}" for p in threads) + " |")
        print("|---|---|" + "---|" * len(threads))
        for (fam, variant, mode), d in sorted(fams.items()):
            label = fam.replace("_nested", ": лучшее вложенное a×b")
            cellsx = []
            for p in threads:
                if p not in d:
                    cellsx.append("")
                    continue
                med, config, speed, spread = d[p]
                txt = f"{speed:.2f}" if speed else f"{med:.2f} с"
                if prog == "bt-mz" and variant in PRAGMA:
                    txt += f" ({config})"
                if spread > 5:
                    txt += " !"
                cellsx.append(txt)
            print(f"| {label} | {describe(mode, variant)} | " + " | ".join(cellsx) + " |")
    print("\nЯчейки: ускорение T(seq)/T по медиане; для BT-MZ на прагмах в скобках внешние x внутренние"
          " потоки; «!» - разброс проходов больше 5 %.")

    if bad:
        print(f"\nНеудачные запуски: {len(bad)}")
        for r in bad[:40]:
            print(f"  {r['program']} {r['class']} {r['mode']} P={r['threads']} проход {r['pass']}: {r['status']}")
    else:
        print("\nНеудачных запусков нет.")
    check_load(dirs)


def check_load(dirs):
    own = re.compile(r"^(cg|bt-mz|hetero)\.|^(taskset|ps|head|sleep|bash|tee|python3|run_)")
    for d in dirs:
        path = os.path.join(d, "load.log")
        if not os.path.exists(path):
            continue
        foreign = defaultdict(float)
        stamp = ""
        with open(path) as f:
            for line in f:
                if line.startswith("==="):
                    stamp = line.strip()
                    continue
                parts = line.split()
                if len(parts) < 5 or parts[0] == "USER":
                    continue
                try:
                    cpu = float(parts[2])
                except ValueError:
                    continue
                comm = parts[4]
                if cpu >= 30 and not own.match(comm):
                    foreign[(parts[0], comm)] = max(foreign[(parts[0], comm)], cpu)
        if foreign:
            print(f"\nПосторонняя нагрузка в {path} (максимум %CPU):")
            for (user, comm), cpu in sorted(foreign.items(), key=lambda x: -x[1]):
                print(f"  {user} {comm}: {cpu:.0f}")
        else:
            print(f"\nПосторонней нагрузки в {path} не замечено (порог 30 % CPU).")


def estimate(calib_dir):
    rows = [r for r in read_runs([calib_dir]) if r["status"] == "OK" and r["seconds"]]
    t = defaultdict(dict)
    for r in rows:
        m = NESTED.match(r["mode"])
        fam = m.group(1) + "_nested" if m else r["mode"]
        key = (r["program"], r["class"], fam)
        prev = t[key].get(r["threads"])
        val = float(r["seconds"])
        t[key][r["threads"]] = val if prev is None else min(prev, val)

    def time_at(key, p):
        d = t.get(key)
        if not d:
            return None
        lo, hi = min(d), max(d)
        if p in d:
            return d[p]
        if lo == hi:
            return d[lo]
        a = math.log(d[hi] / d[lo]) / math.log(hi / lo)
        return d[lo] * (p / lo) ** a

    full = [1, 2, 4, 8, 12, 16, 18]
    slow_b = [1, 4, 18]
    zones = {"A": 16, "B": 64}

    def splits(p, z):
        return sum(1 for b in (2, 3, 4) if p % b == 0 and 2 <= p // b <= z)

    def group(prog, cls, modes, plist, passes=3):
        total = 0.0
        missing = []
        for m in modes:
            for p in plist:
                if m == "seq" and p != plist[0]:
                    continue
                if m.endswith("_nested"):
                    n = splits(p, zones.get(cls, 64))
                    if n == 0:
                        continue
                    base = time_at((prog, cls, m), p) or time_at((prog, cls, m[:-7]), p)
                    if base is None:
                        missing.append(m)
                        continue
                    total += n * base * passes
                    continue
                v = time_at((prog, cls, m), p)
                if v is None:
                    missing.append(m)
                    continue
                total += v * passes
        return total, sorted(set(missing))

    het = {}
    for tasks in (36, 72):
        het[tasks] = f"t{tasks}s100n0"
    cg_modes = ["seq", "omp", "llvm", "bolt", "omptask", "llvmtask", "bolttask", "randws", "new"]
    bt_modes = ["seq", "omp", "omp_nested", "omptask", "llvmtask", "bolttask", "randws", "new", "new_nolpt"]
    slow = ["llvm", "llvm_nested", "bolt", "bolt_nested"]
    het_modes = ["seq", "omp", "llvm", "bolt", "omptask", "llvmtask", "bolttask", "randws", "new",
                 "new_nolpt", "new_off"]
    parts1 = [
        ("CG B", group("cg", "B", cg_modes, full)),
        ("CG B, 1 ES абляции", group("cg", "B", ["old", "new_fixed", "new_iters"], [1])),
        ("hetero 36", group("hetero", het[36], het_modes, full)),
        ("hetero 72", group("hetero", het[72], het_modes, full)),
        ("BT-MZ A", group("bt-mz", "A", bt_modes, full)),
        ("BT-MZ A, LLVM/BOLT на прагмах", group("bt-mz", "A", slow, full)),
        ("llvm_tls", group("bt-mz", "A", ["llvm", "llvm_tls"], [1, 18])),
    ]
    parts2 = [
        ("BT-MZ B", group("bt-mz", "B", bt_modes, full)),
        ("BT-MZ B, LLVM/BOLT на прагмах (P=1,4,18)", group("bt-mz", "B", slow, slow_b)),
        ("BT-MZ B, LLVM/BOLT на прагмах (все P)", group("bt-mz", "B", slow, full)),
    ]
    for name, parts in (("night1", parts1), ("night2", parts2)):
        print(f"\n{name}:")
        total = 0.0
        for label, (sec, missing) in parts:
            note = f"  (нет калибровки: {', '.join(missing)})" if missing else ""
            print(f"  {label:45s} {sec / 3600:6.2f} ч{note}")
            if "все P" not in label:
                total += sec
        print(f"  {'итого (без строки «все P»)':45s} {total / 3600:6.2f} ч")
    print("\nОценка: время между P=1 и P=18 интерполируется степенной функцией, 3 прохода;"
          " hetero с шумом и перезапуски не учтены.")


def main():
    args = sys.argv[1:]
    if not args:
        print(__doc__)
        sys.exit(1)
    if args[0] == "--estimate":
        estimate(args[1])
    else:
        summarize(args)


if __name__ == "__main__":
    main()
