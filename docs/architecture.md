# Architecture — Mini Spark Execution Engine

```
Dataset ops (lazy) ─► lineage DAG: source → narrow* → reduce | join → narrow* ...
action ─► planner: walk lineage; fuse narrow chains; cut a ShuffleMapStage at each wide dependency
        ─► stages in topological order on a spawn ProcessPoolExecutor
map task  ─► read input → fused ops → hash(canonical key) % R → R JSONL blocks (map-side combine optional)
            work_dir/job/shuffle/s<id>/st<stage>-p<part>-a<attempt>/r<reducer>.jsonl
driver    ─► accepts ONE winning attempt per partition (manifest) → barrier → reducers read winners' blocks only
reduce/join task ─► merge by key | left multimap × right stream (Cartesian on duplicate keys)
```
* **Join strategies**: `shuffle` (co-partition both sides), `broadcast` (collect right side, row limit, multimap,
  optional fallback to shuffle), `salted` (hot keys on the left get salt = stable row ordinal % S; matching right
  rows replicated to every salt; salt stripped from output).
* **Failures**: exceptions and dead workers (`BrokenProcessPool` → new pool) are retried up to `max_attempts` with a new
  attempt id; earlier attempts' files are orphans the driver never references.
* **Safety limits**: max input rows, `max_collect`, broadcast row limit; malformed input fails the task with file:line.
* **Serialization**: JSON with tuples preserved (`{"__t__": [...]}`), so outputs match the Python reference exactly.
