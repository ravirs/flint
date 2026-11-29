"""Acceptance tests T01-T05 (PRD 08)."""
from collections import Counter
from pathlib import Path

import pytest

from sparkmini import BroadcastTooLarge, ContractError, Engine, JobError
from sparkmini import udfs as U
from sparkmini.cli import make_data


@pytest.fixture(scope="module")
def eng():
    e = Engine(workers=2)
    yield e
    e.close()


def test_t01_lazy_lineage_narrow_parity_and_uneven_partitions(eng):
    before = eng.tasks_executed
    ds = eng.parallelize(range(1, 11), 4).filter(U.is_even).map(U.square)
    plan = ds.explain()
    assert eng.tasks_executed == before                             # nothing ran before the action
    assert plan.count("Stage") == 1 and "filter(is_even) -> map(square)" in plan   # narrow ops fused
    assert sorted(ds.collect()) == [4, 16, 36, 64, 100] and ds.count() == 5
    assert eng.tasks_executed == before + 8
    assert eng.parallelize([], 3).map(U.square).collect() == []       # empty partitions
    assert sorted(eng.parallelize(range(5), 7).collect()) == list(range(5))   # more partitions than rows


def test_t02_reduce_by_key_with_and_without_combine(eng):
    lines = ["a b a", "c a", "b"] * 300
    words = eng.parallelize(lines, 4).flat_map(U.split_words).map(U.word_one)
    ref = Counter(w for line in lines for w in line.split())
    plain = dict(words.reduce_by_key(U.add, 3, combine=False).collect())
    bytes_plain = eng.jobs[-1]["stages"][0]["shuffle_bytes"]
    comb = dict(words.reduce_by_key(U.add, 3, combine=True).collect())
    bytes_comb = eng.jobs[-1]["stages"][0]["shuffle_bytes"]
    assert plain == comb == dict(ref)
    assert bytes_comb < bytes_plain / 10                             # map-side combine shrinks the shuffle
    with pytest.raises(ContractError):
        words.reduce_by_key(lambda a, b: a + b)                      # closures cannot cross processes
    with pytest.raises(ContractError):
        words.reduce_by_key(U.sub, validate_with=[1, 2, 3])          # not commutative/associative


@pytest.mark.parametrize("strategy", ["shuffle", "broadcast", "salted"])
def test_t03_join_strategies_identical_multisets(eng, strategy):
    orders, names = make_data(3000, 0.7, users=50, seed=3)
    names += [{"user": 9999, "name": "nobody-orders"}]               # missing key on the left
    orders += [{"user": 4242, "amount": 1}]                          # missing key on the right
    ref = Counter((o["user"], (o["amount"], n["name"])) for o in orders for n in names if n["user"] == o["user"])
    left = eng.parallelize(orders, 4).map(U.order_pair)
    right = eng.parallelize(names, 2).map(U.user_pair)
    kw = {"hot_keys": [0], "salts": 4} if strategy == "salted" else {}
    got = Counter(left.join(right, strategy, **kw).collect())
    assert got == ref                                                # duplicates, hot and missing keys


def test_t03_broadcast_limit_rejects_or_falls_back():
    e = Engine(workers=2, broadcast_limit_rows=10)
    left = e.parallelize([(i % 5, i) for i in range(50)], 2)
    right = e.parallelize([(i % 5, -i) for i in range(20)], 2)
    with pytest.raises(BroadcastTooLarge):
        left.join(right, "broadcast").count()
    e.broadcast_fallback = True
    assert left.join(right, "broadcast").count() == 200              # fell back to shuffle join
    assert any(j.get("fallback") for j in e.jobs)
    e.close()


@pytest.mark.parametrize("mode", ["raise", "kill"])
def test_t04_failed_map_task_retries_with_new_attempt_no_duplicates(mode, tmp_path):
    e = Engine(workers=2, work_dir=str(tmp_path / "w"), keep_temp=True)
    data = [(i % 7, 1) for i in range(700)]
    ds = e.parallelize(data, 4).reduce_by_key(U.add, 3, combine=False)
    e.fail_plan = {(1, 2): (1, mode)}                                # map task 2 fails after writing output
    assert dict(ds.collect()) == {k: 100 for k in range(7)}          # exact: orphan attempt ignored
    assert e.jobs[-1]["stages"][0]["retries"] >= 1
    attempts = list((tmp_path / "w").rglob("st1-p2-a*"))
    assert len(attempts) >= 2                                        # failed attempt's files exist, unused
    e.fail_plan = {(1, 0): (5, "raise")}
    with pytest.raises(JobError):                                    # bounded attempts
        ds.collect()
    e.close()


def test_t05_collect_guard_malformed_input_and_cleanup(tmp_path):
    e = Engine(workers=2, max_collect=10, work_dir=str(tmp_path / "w2"))
    with pytest.raises(JobError):
        e.parallelize(range(100), 2).collect()
    assert e.parallelize(range(100), 2).count() == 100              # count is not bound by collect guard
    bad = tmp_path / "bad.jsonl"
    bad.write_text('{"a": 1}\n{oops\n{"a": 3}\n')
    with pytest.raises(JobError, match="malformed JSON"):
        e.read_jsonl(str(bad), 1).count()
    good = tmp_path / "good.jsonl"
    good.write_text("".join(f'{{"user": {i % 3}, "amount": {i}}}\n' for i in range(30)))
    assert e.read_jsonl(str(good), 3).map(U.order_pair).reduce_by_key(U.add).count() == 3
    jobs_dirs = [p for p in Path(tmp_path / "w2").glob("job*")]
    assert jobs_dirs == []                                           # temp shuffle files removed after jobs
    e.close()
