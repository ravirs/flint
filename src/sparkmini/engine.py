"""Driver: immutable lineage DAG -> stages split at wide boundaries (narrow ops fused) -> process-pool scheduler.

Only one successful attempt per (stage, partition) is accepted into the driver's manifest; reducers read only the
winners' shuffle blocks, so orphaned attempt files are ignored. Educational; not PySpark API-compatible.
"""
from __future__ import annotations

import concurrent.futures as cf
import multiprocessing as mp
import shutil
import statistics
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .tasks import dec, dumps, read_jsonl, run_task


class JobError(Exception):
    pass


class ContractError(JobError):
    pass


class BroadcastTooLarge(JobError):
    pass


def _check_fn(fn: Callable, what: str) -> None:
    if not callable(fn) or "<" in getattr(fn, "__qualname__", "<") or fn.__module__ == "__main__":
        raise ContractError(f"{what} must be an importable top-level function (no lambdas/closures), got {fn!r}")


def check_reducer(fn: Callable, samples: list) -> None:
    """Best-effort algebraic check of the associative + commutative contract on sample values."""
    for a in samples:
        for b in samples:
            if fn(a, b) != fn(b, a):
                raise ContractError(f"reducer {fn.__name__} is not commutative on ({a!r}, {b!r})")
            for c in samples[:4]:
                if fn(fn(a, b), c) != fn(a, fn(b, c)):
                    raise ContractError(f"reducer {fn.__name__} is not associative on ({a!r}, {b!r}, {c!r})")


@dataclass
class Dataset:
    engine: "Engine"
    kind: str                      # source | narrow | reduce | join
    parents: tuple = ()
    args: dict = field(default_factory=dict)
    num_partitions: int = 1
    id: int = 0

    # -------- narrow (lazy) --------
    def _narrow(self, op: str, fn: Callable) -> "Dataset":
        _check_fn(fn, op)
        return self.engine._node("narrow", (self,), {"op": (op, fn)}, self.num_partitions)

    def map(self, fn):
        return self._narrow("map", fn)

    def filter(self, fn):
        return self._narrow("filter", fn)

    def flat_map(self, fn):
        return self._narrow("flat_map", fn)

    # -------- wide (lazy) --------
    def reduce_by_key(self, fn, num_partitions: int | None = None, combine: bool = True,
                      validate_with: list | None = None) -> "Dataset":
        _check_fn(fn, "reducer")
        if validate_with:
            check_reducer(fn, validate_with)
        return self.engine._node("reduce", (self,), {"fn": fn, "combine": combine},
                                 num_partitions or self.num_partitions)

    def join(self, other: "Dataset", strategy: str = "shuffle", num_partitions: int | None = None,
             hot_keys: list | None = None, salts: int = 4) -> "Dataset":
        if strategy not in ("shuffle", "broadcast", "salted"):
            raise ContractError("strategy must be shuffle | broadcast | salted")
        if strategy == "salted" and not hot_keys:
            raise ContractError("salted join needs hot_keys")
        return self.engine._node("join", (self, other), {"strategy": strategy, "hot_keys": hot_keys or [],
                                                         "salts": salts}, num_partitions or self.num_partitions)

    # -------- actions --------
    def collect(self) -> list:
        return self.engine.run(self, "collect")

    def count(self) -> int:
        return self.engine.run(self, "count")

    def explain(self) -> str:
        return self.engine.explain(self)


@dataclass
class Stage:
    id: int
    input_specs: list[dict]        # one per task
    ops: list
    output: dict
    parents: list["Stage"] = field(default_factory=list)
    label: str = ""
    results: dict = field(default_factory=dict)
    metrics: list = field(default_factory=list)
    retries: int = 0


class Engine:
    def __init__(self, workers: int = 2, max_attempts: int = 3, broadcast_limit_rows: int = 50_000,
                 broadcast_fallback: bool = False, max_collect: int = 2_000_000, max_input_rows: int = 5_000_000,
                 work_dir: str | None = None, keep_temp: bool = False) -> None:
        self.workers, self.max_attempts = workers, max_attempts
        self.broadcast_limit, self.broadcast_fallback = broadcast_limit_rows, broadcast_fallback
        self.max_collect, self.max_input_rows = max_collect, max_input_rows
        self.root = Path(work_dir or tempfile.mkdtemp(prefix="sparkmini-"))
        self.keep_temp = keep_temp
        self._ids = 0
        self.tasks_executed = 0
        self.jobs: list[dict] = []
        # fault injection: (stage ordinal, partition) -> (attempts that fail, "raise" | "kill")
        self.fail_plan: dict[tuple[int, int], tuple[int, str]] = {}

    def _node(self, kind, parents, args, n) -> Dataset:
        if not 1 <= n <= 1024:
            raise ContractError("num_partitions must be 1..1024")
        self._ids += 1
        return Dataset(self, kind, parents, args, n, self._ids)

    # ------------------------------------------------------------------ sources
    def parallelize(self, data, num_partitions: int = 4) -> Dataset:
        data = list(data)
        if len(data) > self.max_input_rows:
            raise ContractError(f"input of {len(data)} rows exceeds limit {self.max_input_rows}")
        d = self.root / "input" / f"ds{self._ids + 1}"
        d.mkdir(parents=True, exist_ok=True)
        paths = []
        for p in range(num_partitions):  # contiguous slices -> uneven/empty partitions are possible
            chunk = data[p * len(data) // num_partitions:(p + 1) * len(data) // num_partitions]
            path = d / f"part-{p}.jsonl"
            path.write_text("".join(dumps(x) + "\n" for x in chunk))
            paths.append({"kind": "source", "path": str(path)})
        return self._node("source", (), {"inputs": paths}, num_partitions)

    def read_jsonl(self, path: str, num_partitions: int = 4) -> Dataset:
        n = sum(1 for _ in open(path))
        if n > self.max_input_rows:
            raise ContractError("input file too large")
        specs = [{"kind": "source", "path": str(Path(path).resolve()), "start": p * n // num_partitions,
                  "end": (p + 1) * n // num_partitions} for p in range(num_partitions)]
        return self._node("source", (), {"inputs": specs}, num_partitions)

    # ------------------------------------------------------------------ planning
    def plan(self, ds: Dataset, action: str) -> Stage:
        self._sid, self._shuf = 0, 0
        inputs, ops, parents = self._pipeline(ds)
        out = {"kind": "count" if action == "count" else "result"}
        return self._stage(inputs, ops, out, parents, f"result({action})")

    def _stage(self, inputs, ops, output, parents, label) -> Stage:
        self._sid += 1
        return Stage(self._sid, inputs, ops, output, parents, label)

    def _map_stage(self, ds: Dataset, n: int, combine=None, extra_ops=()) -> Stage:
        inputs, ops, parents = self._pipeline(ds)
        self._shuf += 1
        return self._stage(inputs, ops + list(extra_ops), {"kind": "shuffle", "shuffle_id": self._shuf,
                                                           "reducers": n, "combine": combine}, parents,
                           f"shuffle-map#{self._shuf}")

    def _pipeline(self, ds: Dataset) -> tuple[list[dict], list, list[Stage]]:
        """Returns per-task input specs, fused narrow ops, and parent stages."""
        if ds.kind == "source":
            return list(ds.args["inputs"]), [], []
        if ds.kind == "narrow":
            inputs, ops, parents = self._pipeline(ds.parents[0])
            return inputs, ops + [ds.args["op"]], parents
        n = ds.num_partitions
        if ds.kind == "reduce":
            m = self._map_stage(ds.parents[0], n, ds.args["fn"] if ds.args["combine"] else None)
            return [{"kind": "shuffle_reduce", "fn": ds.args["fn"], "from": m.id, "reducer": r} for r in range(n)], [], [m]
        left, right = ds.parents
        strategy = ds.args["strategy"]
        if strategy == "broadcast":
            rin, rops, rparents = self._pipeline(right)
            b = self._stage(rin, rops, {"kind": "result"}, rparents, "broadcast-collect")
            inputs, ops, parents = self._pipeline(left)
            return inputs, ops + [("bjoin", {"from_stage": b.id})], parents + [b]
        salt = strategy == "salted"
        hot, salts = ds.args["hot_keys"], ds.args["salts"]
        lm = self._map_stage(left, n, extra_ops=[("salt_left", hot, salts)] if salt else [])
        rm = self._map_stage(right, n, extra_ops=[("salt_right", hot, salts)] if salt else [])
        return [{"kind": "shuffle_join", "from_left": lm.id, "from_right": rm.id, "reducer": r, "unsalt": salt}
                for r in range(n)], [], [lm, rm]

    def explain(self, ds: Dataset) -> str:
        root = self.plan(ds, "collect")
        lines: list[str] = []

        def walk(st: Stage, depth: int) -> None:
            ops = " -> ".join(o[0] if not callable(o[1]) else f"{o[0]}({o[1].__name__})" for o in st.ops) or "(none)"
            lines.append(f"{'  ' * depth}Stage {st.id} [{st.label}] tasks={len(st.input_specs)} "
                         f"input={st.input_specs[0]['kind'] if st.input_specs else '-'} fused ops: {ops}")
            for p in st.parents:
                walk(p, depth + 1)
        walk(root, 0)
        return "\n".join(lines)

    # ------------------------------------------------------------------ execution
    def run(self, ds: Dataset, action: str) -> Any:
        try:
            return self._run(ds, action)
        except BroadcastTooLarge:
            if not self.broadcast_fallback:
                raise
            self.jobs.append({"job": len(self.jobs) + 1, "fallback": "broadcast -> shuffle join"})
            return self._run(self._without_broadcast(ds), action)

    def _without_broadcast(self, ds: Dataset) -> Dataset:
        parents = tuple(self._without_broadcast(p) for p in ds.parents)
        args = dict(ds.args)
        if ds.kind == "join" and args.get("strategy") == "broadcast":
            args["strategy"] = "shuffle"
        return Dataset(self, ds.kind, parents, args, ds.num_partitions, ds.id)

    def _run(self, ds: Dataset, action: str) -> Any:
        job = len(self.jobs) + 1
        root = self.plan(ds, action)
        order: list[Stage] = []

        def topo(st: Stage) -> None:
            for p in st.parents:
                topo(p)
            if st not in order:
                order.append(st)
        topo(root)
        work = self.root / f"job{job}"
        t0 = time.perf_counter()
        self._pool = self._new_pool()
        try:
            by_id = {}
            for ordinal, st in enumerate(order, 1):
                self._run_stage(st, ordinal, by_id, work, job)
                by_id[st.id] = st
            if action == "count":
                result: Any = sum(r["output_rows"] for r in root.results.values())
            else:
                total = sum(r["output_rows"] for r in root.results.values())
                if total > self.max_collect:
                    raise JobError(f"collect of {total} rows exceeds max_collect={self.max_collect}")
                result = [rec for p in sorted(root.results) for rec in read_jsonl(root.results[p]["path"])]
        finally:
            self._pool.shutdown(cancel_futures=True)
        self.jobs.append(self._job_metrics(job, order, time.perf_counter() - t0))
        if not self.keep_temp:
            shutil.rmtree(work, ignore_errors=True)
        return result

    def _resolve(self, spec: dict, by_id: dict[int, Stage]) -> dict:
        s = dict(spec)
        if s["kind"] == "shuffle_reduce":
            s["blocks"] = self._blocks(by_id[s.pop("from")], s["reducer"])
        elif s["kind"] == "shuffle_join":
            s["left"] = self._blocks(by_id[s.pop("from_left")], s["reducer"])
            s["right"] = self._blocks(by_id[s.pop("from_right")], s["reducer"])
        return s

    @staticmethod
    def _blocks(stage: Stage, reducer: int) -> list[str]:
        return [b["path"] for p in sorted(stage.results) for b in stage.results[p]["blocks"] if b["reducer"] == reducer]

    def _ops(self, ops: list, by_id: dict[int, Stage]) -> list:
        out = []
        for op in ops:
            if op[0] == "bjoin":
                b = by_id[op[1]["from_stage"]]
                rows = sum(r["output_rows"] for r in b.results.values())
                if rows > self.broadcast_limit:
                    raise BroadcastTooLarge(f"broadcast side has {rows} rows > limit {self.broadcast_limit}")
                path = Path(next(iter(b.results.values()))["path"]).with_name(f"broadcast-st{b.id}.jsonl")
                path.write_text("".join(open(r["path"]).read() for _, r in sorted(b.results.items())))
                out.append(("bjoin", str(path)))
            else:
                out.append(op)
        return out

    def _new_pool(self) -> cf.ProcessPoolExecutor:
        return cf.ProcessPoolExecutor(max_workers=self.workers, mp_context=mp.get_context("spawn"))

    def _run_stage(self, st: Stage, ordinal: int, by_id, work: Path, job: int) -> None:
        ops = self._ops(st.ops, by_id)
        attempts = {p: 0 for p in range(len(st.input_specs))}

        def submit(p: int):
            spec = {"job": job, "stage": st.id, "partition": p, "attempt": attempts[p],
                    "input": self._resolve(st.input_specs[p], by_id), "ops": ops, "output": st.output,
                    "work_dir": str(work), "fail": False}
            n_fail, mode = self.fail_plan.get((ordinal, p), (0, "raise"))
            if attempts[p] < n_fail:
                spec["fail"] = mode
            return self._pool.submit(run_task, spec)

        running = {submit(p): p for p in attempts}
        while running:
            done, _ = cf.wait(running, return_when=cf.FIRST_COMPLETED)
            for fut in done:
                p = running.pop(fut)
                try:
                    res = fut.result()
                except cf.process.BrokenProcessPool as exc:  # a worker process died: new pool, retry all
                    self._pool.shutdown(cancel_futures=True)
                    self._pool = self._new_pool()
                    lost = [p] + list(running.values())
                    running.clear()
                    for q in lost:
                        attempts[q] += 1
                        st.retries += 1
                        if attempts[q] >= self.max_attempts:
                            raise JobError(f"stage {st.id} partition {q}: worker died {attempts[q]} times") from exc
                        running[submit(q)] = q
                    break
                except Exception as exc:  # noqa: BLE001 - task failure: retry immutable inputs
                    attempts[p] += 1
                    st.retries += 1
                    if attempts[p] >= self.max_attempts:
                        raise JobError(f"stage {st.id} ({st.label}) partition {p} failed after "
                                       f"{attempts[p]} attempts: {exc}") from exc
                    running[submit(p)] = p
                    continue
                if p not in st.results:  # driver accepts exactly one winning attempt
                    st.results[p] = res
                    self.tasks_executed += 1
        st.metrics = [st.results[p] for p in sorted(st.results)]

    @staticmethod
    def _job_metrics(job: int, order: list[Stage], seconds: float) -> dict:
        stages = []
        for st in order:
            rows = [m["input_rows"] for m in st.metrics]
            durs = sorted(m["duration_s"] for m in st.metrics)
            stages.append({"stage": st.id, "label": st.label, "tasks": len(st.metrics), "retries": st.retries,
                           "max_input_rows": max(rows), "median_input_rows": statistics.median(rows),
                           "output_rows": sum(m["output_rows"] for m in st.metrics),
                           "shuffle_bytes": sum(m["bytes_written"] for m in st.metrics) if st.output["kind"] == "shuffle" else 0,
                           "p95_task_s": round(durs[min(len(durs) - 1, int(0.95 * len(durs)))], 4),
                           "partition_rows": rows})
        return {"job": job, "seconds": round(seconds, 3), "stages": stages}

    def close(self) -> None:
        if not self.keep_temp:
            shutil.rmtree(self.root, ignore_errors=True)


__all__ = ["BroadcastTooLarge", "ContractError", "Dataset", "Engine", "JobError", "check_reducer", "dec"]
