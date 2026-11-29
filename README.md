# 08 · Mini Spark Execution Engine

A Spark-**inspired** local batch engine: lazy immutable lineage, narrow-op fusion into stages, a bounded spawn
process pool, deterministic hash shuffle with optional map-side combine, **shuffle / broadcast / salted** joins with
duplicate-key Cartesian semantics, task retries with attempt-specific outputs, and per-stage skew metrics. PRD:
`claudeprojects/08_mini_spark_execution_engine.pdf`. *Not PySpark-compatible.*

## Quickstart
```bash
cd projects/08-mini-spark
PYTHONPATH=src python -m sparkmini demo --rows 100000 --skew 0.8 --join all
python -m pytest -q && python benchmarks/bench.py --quick
```
```python
from sparkmini import Engine
from sparkmini import udfs as U            # functions must be importable (no lambdas)
e = Engine(workers=4)
counts = e.parallelize(["a b a"] * 1000, 4).flat_map(U.split_words).map(U.word_one).reduce_by_key(U.add)
print(counts.explain()); print(counts.collect())
```

## Requirement status
| Req | Pri | Status | Evidence |
|---|---|---|---|
| FR-01 lazy lineage, sources | P0 | ✅ pass | T01, T05 |
| FR-02 actions, stage planning, process pool | P0 | ✅ pass | T01, T02 |
| FR-03 hash shuffle + combine | P0 | ✅ pass | T02, T04 |
| FR-04 shuffle + broadcast joins, broadcast limit | P0 | ✅ pass | T03 |
| FR-05 salting + attempt-aware retries | P1 | ✅ pass | T03, T04 |

## Benchmark
`benchmarks/bench.py` compares strategies on uniform vs 80%-hot-key data (100K/1M rows full, 30K quick), 8/16
partitions, 2/4 workers: seconds, shuffle bytes, max/median task input, p95 task time, retry overhead, and shows a
many-to-many explosion that repartitioning cannot fix. Target: salting cuts the largest task input ≥ 2×.

## Limitations
No Catalyst/SQL, spill, AQE, caching or cluster manager; functions must be trusted, deterministic and picklable.
See [docs/architecture.md](docs/architecture.md).
