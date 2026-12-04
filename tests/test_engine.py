import time

import pytest

from app.engine import Engine


def wait_for(engine, ids, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        if all(engine.get(i).status in ("done", "dead") for i in ids):
            return
        time.sleep(0.01)
    raise AssertionError("timeout")


@pytest.fixture
def engine():
    e = Engine(workers=4, backoff_base=0.01)
    e.start()
    yield e
    e.stop()


def test_task_completes(engine):
    t = engine.submit("sum", {"numbers": [1, 2, 3]})
    wait_for(engine, [t.id])
    assert engine.get(t.id).status == "done"
    assert engine.get(t.id).result == {"sum": 6}


def test_failing_task_retries_then_goes_to_dead_letter(engine):
    t = engine.submit("fail", {}, max_retries=2)
    wait_for(engine, [t.id])
    got = engine.get(t.id)
    assert got.status == "dead"
    assert got.attempts == 3  # first try + 2 retries
    assert got.error == "task always fails"
    assert [x.id for x in engine.list("dead")] == [t.id]


def test_requeue_dead_task(engine):
    t = engine.submit("fail", {}, max_retries=0)
    wait_for(engine, [t.id])
    assert engine.requeue_dead(t.id) is not None
    time.sleep(0.2)
    wait_for(engine, [t.id])
    assert engine.get(t.id).status == "dead"
    assert engine.requeue_dead("nope") is None


def test_priority_order_with_single_worker():
    e = Engine(workers=1, backoff_base=0.01)
    order = []
    import app.engine as eng
    eng.HANDLERS["rec"] = lambda p: order.append(p["n"]) or {}
    for n, pr in [(1, "low"), (2, "normal"), (3, "high"), (4, "high"), (5, "low")]:
        e.submit("rec", {"n": n}, priority=pr)
    e.start()
    time.sleep(0.5)
    e.stop()
    del eng.HANDLERS["rec"]
    assert order == [3, 4, 2, 1, 5]


def test_unknown_type_and_priority_rejected(engine):
    with pytest.raises(ValueError):
        engine.submit("nope", {})
    with pytest.raises(ValueError):
        engine.submit("echo", {}, priority="urgent")


def test_flaky_tasks_mostly_recover_with_retries(engine):
    ids = [engine.submit("flaky", {"fail_rate": 0.5}, max_retries=8).id for _ in range(50)]
    wait_for(engine, ids)
    done = sum(engine.get(i).status == "done" for i in ids)
    assert done >= 45


def test_throughput_10000_tasks_processed():
    e = Engine(workers=8, backoff_base=0.01)
    e.start()
    start = time.time()
    ids = [e.submit("echo", {"i": i}).id for i in range(10000)]
    wait_for(e, ids, timeout=120)
    elapsed = time.time() - start
    e.stop()
    assert e.stats()["done"] == 10000
    print(f"10000 tasks in {elapsed:.2f}s")


def test_state_survives_restart(tmp_path):
    db = str(tmp_path / "t.db")
    a = Engine(workers=2, db_path=db)
    a.start()
    t = a.submit("sum", {"numbers": [5, 5]})
    wait_for(a, [t.id])
    a.stop()
    b = Engine(workers=2, db_path=db)
    assert b.get(t.id).status == "done"
    assert b.get(t.id).result == {"sum": 10}
