"""Worker side: serialization, stable hashing and the single task entry point executed in worker processes."""
from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any, Iterator


class TaskError(Exception):
    pass


class InjectedFailure(TaskError):
    pass


# ------------------------------------------------------------------ JSON with tuples preserved
def enc(o: Any) -> Any:
    if isinstance(o, tuple):
        return {"__t__": [enc(x) for x in o]}
    if isinstance(o, list):
        return [enc(x) for x in o]
    if isinstance(o, dict):
        return {str(k): enc(v) for k, v in o.items()}
    return o


def dec(o: Any) -> Any:
    if isinstance(o, dict):
        if set(o) == {"__t__"}:
            return tuple(dec(x) for x in o["__t__"])
        return {k: dec(v) for k, v in o.items()}
    if isinstance(o, list):
        return [dec(x) for x in o]
    return o


def dumps(rec: Any) -> str:
    return json.dumps(enc(rec), separators=(",", ":"))


def stable_hash(key: Any) -> int:
    """Canonical serialization -> SHA-256; identical across processes (unlike salted hash())."""
    return int.from_bytes(hashlib.sha256(json.dumps(enc(key), sort_keys=True, separators=(",", ":")).encode())
                          .digest()[:8], "big")


def read_jsonl(path: str, start: int = 0, end: int | None = None) -> Iterator[Any]:
    with open(path) as fh:
        for i, line in enumerate(fh):
            if i < start:
                continue
            if end is not None and i >= end:
                break
            if not line.strip():
                continue
            try:
                yield dec(json.loads(line))
            except ValueError as exc:
                raise TaskError(f"malformed JSON at {Path(path).name}:{i + 1}: {exc}") from None


# ------------------------------------------------------------------ input readers
def _input(spec: dict, counter: list[int]) -> Iterator[Any]:
    """Yield input records; counter[0] counts raw records read (task input size, used for skew metrics)."""
    inp = spec["input"]
    kind = inp["kind"]
    if kind == "source":
        for rec in read_jsonl(inp["path"], inp.get("start", 0), inp.get("end")):
            counter[0] += 1
            yield rec
    elif kind == "shuffle_reduce":
        fn, acc = inp["fn"], {}
        for block in inp["blocks"]:
            for k, v in read_jsonl(block):
                counter[0] += 1
                acc[k] = fn(acc[k], v) if k in acc else v
        yield from acc.items()
    elif kind == "shuffle_join":
        left: dict[Any, list] = {}
        for block in inp["left"]:  # per-key buffer of the left side (documented memory cost)
            for k, v in read_jsonl(block):
                counter[0] += 1
                left.setdefault(k, []).append(v)
        for block in inp["right"]:
            for k, rv in read_jsonl(block):
                counter[0] += 1
                for lv in left.get(k, ()):
                    yield (k[0] if inp.get("unsalt") else k, (lv, rv))  # Cartesian on duplicate keys
    else:
        raise TaskError(f"unknown input kind {kind}")


def _apply(ops: list, it: Iterator[Any], partition: int) -> Iterator[Any]:
    for op in ops:
        it = _one(op, it, partition)
    return it


def _one(op: tuple, it: Iterator[Any], partition: int) -> Iterator[Any]:
    kind = op[0]
    if kind == "map":
        return (op[1](x) for x in it)
    if kind == "filter":
        return (x for x in it if op[1](x))
    if kind == "flat_map":
        return (y for x in it for y in op[1](x))
    if kind == "bjoin":
        table: dict[Any, list] = {}
        for k, v in read_jsonl(op[1]):
            table.setdefault(k, []).append(v)  # multimap: duplicate keys keep every value
        return ((k, (v, bv)) for k, v in it for bv in table.get(k, ()))
    if kind == "salt_left":  # spread hot keys over salts by stable row ordinal
        hot, salts = set(map(dumps, op[1])), op[2]
        return (((k, (partition * 1_000_003 + i) % salts if dumps(k) in hot else 0), v)
                for i, (k, v) in enumerate(it))
    if kind == "salt_right":  # replicate matching small-side records for every salt
        hot, salts = set(map(dumps, op[1])), op[2]
        return (((k, s), v) for k, v in it for s in (range(salts) if dumps(k) in hot else (0,)))
    raise TaskError(f"unknown op {kind}")


# ------------------------------------------------------------------ the task
def run_task(spec: dict) -> dict:
    t0 = time.perf_counter()
    counter = [0]
    out = spec["output"]
    base = Path(spec["work_dir"])
    tag = f"st{spec['stage']}-p{spec['partition']}-a{spec['attempt']}"
    rows = written = 0
    result: dict = {}
    it = _apply(spec["ops"], _input(spec, counter), spec["partition"])
    if out["kind"] == "shuffle":
        n, comb = out["reducers"], out.get("combine")
        d = base / "shuffle" / f"s{out['shuffle_id']}" / tag
        d.mkdir(parents=True, exist_ok=True)
        buckets: list[Any] = [{} if comb else [] for _ in range(n)]
        for rec in it:
            if not (isinstance(rec, tuple) and len(rec) == 2):
                raise TaskError(f"wide operations need (key, value) pairs, got {rec!r:.80}")
            k, v = rec
            b = buckets[stable_hash(k) % n]
            if comb:
                b[k] = comb(b[k], v) if k in b else v  # map-side combine
            else:
                b.append(rec)
            rows += 1
        blocks = []
        for r, b in enumerate(buckets):
            path = d / f"r{r}.jsonl"
            items = b.items() if comb else b
            data = "".join(dumps(x) + "\n" for x in items)
            path.write_text(data)
            written += len(data)
            blocks.append({"reducer": r, "path": str(path), "rows": len(b), "bytes": len(data)})
        result["blocks"] = blocks
    elif out["kind"] == "count":
        rows = sum(1 for _ in it)
    else:  # result / broadcast
        path = base / "result" / f"{tag}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w") as fh:
            for rec in it:
                line = dumps(rec) + "\n"
                fh.write(line)
                written += len(line)
                rows += 1
        result["path"] = str(path)
    if spec.get("fail") == "kill":
        os._exit(13)  # simulated worker crash after writing its shuffle output
    if spec.get("fail"):
        raise InjectedFailure(f"injected failure after writing output of {tag} (pid {os.getpid()})")
    return result | {"partition": spec["partition"], "attempt": spec["attempt"], "input_rows": counter[0],
                     "output_rows": rows, "bytes_written": written, "duration_s": time.perf_counter() - t0}
