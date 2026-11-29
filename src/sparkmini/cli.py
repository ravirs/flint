"""CLI: sparkmini demo --rows N --skew S --join shuffle|broadcast|salted|all."""
from __future__ import annotations

import argparse
import random
from collections import Counter

from . import udfs as U
from .engine import Engine, JobError


def make_data(rows: int, skew: float, users: int = 1000, seed: int = 7):
    rng = random.Random(seed)
    orders = [{"user": 0 if rng.random() < skew else rng.randrange(1, users), "amount": rng.randrange(1, 100)}
              for _ in range(rows)]
    names = [{"user": u, "name": f"user-{u}"} for u in range(users)] + [{"user": 0, "name": "user-0-alias"}]
    return orders, names


def reference_join_count(orders, names) -> int:
    per = Counter(n["user"] for n in names)
    return sum(per[o["user"]] for o in orders)


def demo(rows: int, skew: float, strategy: str, workers: int) -> int:
    orders, names = make_data(rows, skew)
    expected = reference_join_count(orders, names)
    e = Engine(workers=workers, broadcast_limit_rows=5000)
    left = e.parallelize(orders, 8).map(U.order_pair)
    right = e.parallelize(names, 2).map(U.user_pair)
    print(f"Plan for a shuffle join (nothing has executed yet: tasks_executed={e.tasks_executed}):")
    print(left.join(right, "shuffle").explain())
    print(f"\n{rows} orders, {skew:.0%} on hot user 0 (which has 2 name rows -> duplicate-key Cartesian); "
          f"reference join rows = {expected}")
    print(f"{'strategy':<10} {'rows':>9} {'exact':>6} {'max task in':>12} {'median':>8} {'secs':>6}  shuffle bytes")
    for strat in (["shuffle", "broadcast", "salted"] if strategy == "all" else [strategy]):
        kw = {"hot_keys": [0], "salts": 8} if strat == "salted" else {}
        got = left.join(right, strat, **kw).count()
        job = e.jobs[-1]
        last = job["stages"][-1]
        shuffle = sum(s["shuffle_bytes"] for s in job["stages"])
        print(f"{strat:<10} {got:>9} {str(got == expected):>6} {last['max_input_rows']:>12} "
              f"{last['median_input_rows']:>8} {job['seconds']:>6}  {shuffle}")
    e.fail_plan = {(1, 3): (1, "raise")}
    got = left.join(right, "shuffle").count()
    print(f"\nInjected failure in map task 3 (after it wrote shuffle files): retries="
          f"{sum(s['retries'] for s in e.jobs[-1]['stages'])}, count still exact: {got == expected}")
    e.fail_plan = {}
    words = e.parallelize(["a b a c", "b a d", "a"] * 2000, 4).flat_map(U.split_words).map(U.word_one)
    for comb in (False, True):
        res = dict(words.reduce_by_key(U.add, 4, combine=comb).collect())
        print(f"word count combine={comb!s:<5} -> a={res['a']} shuffle bytes={e.jobs[-1]['stages'][0]['shuffle_bytes']}")
    e.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="sparkmini")
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("demo")
    d.add_argument("--rows", type=int, default=100_000)
    d.add_argument("--skew", type=float, default=0.8)
    d.add_argument("--join", choices=["shuffle", "broadcast", "salted", "all"], default="all")
    d.add_argument("--workers", type=int, default=4)
    args = ap.parse_args(argv)
    try:
        return demo(args.rows, args.skew, args.join, args.workers)
    except JobError as exc:
        print(f"job failed: {exc}")
        return 2
