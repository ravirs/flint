<!-- standalone:begin -->
# Flint

**Spark-style batch engine: lazy lineage, stage planning, shuffles, broadcast and salted skew joins.**

[![ci](https://github.com/ravirs/flint/actions/workflows/ci.yml/badge.svg)](https://github.com/ravirs/flint/actions/workflows/ci.yml) [![page](https://img.shields.io/badge/page-flint-2a78d6)](https://ravirs.github.io/flint/) [![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Distributed batch engines pipeline narrow transformations and pay for wide ones with shuffles, skew and stragglers. This Spark-inspired engine has lazy lineage, stage planning, a process pool, hash shuffles and three join strategies.

**Highlights**

- On an 80%-hot-key join, salting cut the largest task's input 2.5x while returning exactly the same rows as shuffle and broadcast joins.
- Map-side combine shrank a word-count shuffle from 288 KB to 328 bytes.
- Killing a worker after it wrote shuffle files triggers a retry with a new attempt id; the driver only accepts one winning attempt, so orphaned files never produce duplicates.

Project page: https://ravirs.github.io/flint/ · by [Ravindra Sawant](https://www.linkedin.com/in/ravindra-sawant-7164193/) · [all my work](https://ravirs.github.io/)
<!-- standalone:end -->

## Overview
A Spark-**inspired** local batch engine: lazy immutable lineage, narrow-op fusion into stages, a bounded spawn
process pool, deterministic hash shuffle with optional map-side combine, **shuffle / broadcast / salted** joins with
duplicate-key Cartesian semantics, task retries with attempt-specific outputs, and per-stage skew metrics. Built to a four-page product spec (requirements below). *Not PySpark-compatible.*

## Quickstart
```bash
pip install -r requirements.txt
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

<!-- series:begin -->
## More systems I've built from scratch

| Area | Projects |
|---|---|
| Storage & data systems | [Strata](https://github.com/ravirs/strata) · [Tidelog](https://github.com/ravirs/tidelog) · [Floe](https://github.com/ravirs/floe) · [Watermark](https://github.com/ravirs/watermark) · [Warden](https://github.com/ravirs/warden) · [SnapshotDB](https://github.com/ravirs/snapshotdb) |
| AI infrastructure | [Nearline](https://github.com/ravirs/nearline) · [KVPager](https://github.com/ravirs/kvpager) · [Batchwise](https://github.com/ravirs/batchwise) · [Steadyhand](https://github.com/ravirs/steadyhand) · [Toolgate](https://github.com/ravirs/toolgate) |
| Distributed systems | [Quorum](https://github.com/ravirs/quorum) · [Tandem](https://github.com/ravirs/tandem) · [Burrow](https://github.com/ravirs/burrow) |

Everything else I build (iOS apps, ML/AI tools): **https://ravirs.github.io/**

*Built with [Claude Code](https://claude.com/claude-code) as an AI pair programmer from a written spec, then reviewed and verified with the acceptance tests and benchmarks above.*
<!-- series:end -->
