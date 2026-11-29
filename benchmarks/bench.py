"""Join/skew benchmark (PRD 08): uniform vs 80% hot-key data, shuffle vs broadcast vs salted joins, 2/4 workers.

Reports stage time, shuffle bytes, max/median task input rows, p95 task time, output rows, retry overhead and a
many-to-many explosion case. Local processes - not cluster Spark performance.
Usage: python benchmarks/bench.py [--quick]
"""
import argparse
import json
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from sparkmini import Engine  # noqa: E402
from sparkmini import udfs as U  # noqa: E402
from sparkmini.cli import make_data, reference_join_count  # noqa: E402


def run_join(e, orders, names, strategy, parts):
    left = e.parallelize(orders, parts).map(U.order_pair)
    right = e.parallelize(names, 2).map(U.user_pair)
    kw = {"hot_keys": [0], "salts": 8} if strategy == "salted" else {}
    t = time.perf_counter()
    n = left.join(right, strategy, **kw).count()
    secs = time.perf_counter() - t
    job = e.jobs[-1]
    last = job["stages"][-1]
    return n, secs, job, last


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    sizes = [30_000] if args.quick else [100_000, 1_000_000]
    t0, rows = time.perf_counter(), []
    for workers in ((4,) if args.quick else (2, 4)):
        e = Engine(workers=workers, broadcast_limit_rows=50_000, max_collect=10_000_000)
        for n in sizes:
            for skew in (0.0, 0.8):
                orders, names = make_data(n, skew, users=2000)
                expected = reference_join_count(orders, names)
                for parts in ((8,) if args.quick else (8, 16)):
                    for strategy in ("shuffle", "broadcast", "salted"):
                        got, secs, job, last = run_join(e, orders, names, strategy, parts)
                        rows.append({"rows": n, "skew": skew, "partitions": parts, "workers": workers,
                                     "strategy": strategy, "output_rows": got, "exact": got == expected,
                                     "seconds": round(secs, 3),
                                     "shuffle_bytes": sum(s["shuffle_bytes"] for s in job["stages"]),
                                     "max_task_input": last["max_input_rows"],
                                     "median_task_input": last["median_input_rows"], "p95_task_s": last["p95_task_s"]})
                        print(rows[-1])
        e.fail_plan = {(1, 1): (1, "raise")}
        orders, names = make_data(sizes[0], 0.8, users=2000)
        _, retry_secs, job, _ = run_join(e, orders, names, "shuffle", 8)
        e.fail_plan = {}
        _, clean_secs, _, _ = run_join(e, orders, names, "shuffle", 8)
        e.close()
    many = Engine(workers=4)
    a = many.parallelize([(1, i) for i in range(300)], 8)
    b = many.parallelize([(1, -i) for i in range(300)], 8)
    explosion = {p: a.join(b, "shuffle", num_partitions=p).count() for p in (4, 16)}
    many.close()
    skewed = [r for r in rows if r["skew"] == 0.8 and r["rows"] == sizes[0] and r["partitions"] == 8]
    sh = next(r for r in skewed if r["strategy"] == "shuffle")
    sa = next(r for r in skewed if r["strategy"] == "salted")
    reduction = sh["max_task_input"] / sa["max_task_input"]
    targets = [
        {"name": "salting cuts the largest task input >= 2x on the hot-key fixture", "target": ">= 2x",
         "actual": f"{reduction:.2f}x ({sh['max_task_input']} -> {sa['max_task_input']})", "met": reduction >= 2},
        {"name": "exact output parity across all strategies", "target": "all exact",
         "actual": "all exact" if all(r["exact"] for r in rows) else "MISMATCH", "met": all(r["exact"] for r in rows)},
        {"name": "many-to-many key explosion is not fixed by repartitioning", "target": "same output",
         "actual": f"{explosion}", "met": len(set(explosion.values())) == 1},
    ]
    result = {"project": "08", "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "mode": "quick" if args.quick else "full", "python": platform.python_version(),
              "platform": platform.platform(), "params": {"sizes": sizes, "users": 2000, "salts": 8},
              "headline": {"salting_max_task_reduction_x": round(reduction, 2),
                           "retry_overhead_s": round(retry_secs - clean_secs, 3)},
              "targets": targets, "rows": rows, "many_to_many": explosion,
              "runtime_s": round(time.perf_counter() - t0, 2)}
    out = Path(__file__).parent / "results"
    out.mkdir(parents=True, exist_ok=True)
    (out / "latest.json").write_text(json.dumps(result, indent=1))
    for t in targets:
        print(("MET  " if t["met"] else "MISS ") + t["name"] + " :: " + t["actual"])


if __name__ == "__main__":
    main()
