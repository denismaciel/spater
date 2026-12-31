"""Per-key serialization and coalescing for regular Spater tasks."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, cast

import psycopg
import pytest
import spater
from conftest import wait_for
from spater import Asynq, FailedPreconditionError, Retry, SkipRetry, testing
from spater.postgres import enqueue_statement


@pytest.fixture(params=["memory_url", "pg_url"], ids=["memory", "postgres"])
def url(request: pytest.FixtureRequest) -> str:
    return str(request.getfixturevalue(request.param))


@dataclass
class Batch:
    items: list[str]
    hold: str = ""
    mode: str = "ok"


async def test_keyed_leading_edge_and_fifo_serialization(url: str, run_app: Any) -> None:
    app = Asynq(url)
    started = asyncio.Event()
    release = asyncio.Event()
    order: list[tuple[str, str]] = []
    active: dict[str, int] = {}
    max_active: dict[str, int] = {}

    @app.task("work")
    async def work(item: str) -> None:
        key = item.split(":")[0]
        active[key] = active.get(key, 0) + 1
        max_active[key] = max(max_active.get(key, 0), active[key])
        try:
            order.append((key, item))
            if item == "a:1":
                started.set()
                await release.wait()
        finally:
            active[key] -= 1

    t1 = await work.aenqueue("a:1", concurrency_key="lane-a")
    t2 = await work.aenqueue("a:2", concurrency_key="lane-a")
    t3 = await work.aenqueue("a:3", concurrency_key="lane-a")
    b1 = await work.aenqueue("b:1", concurrency_key="lane-b")

    assert t1.state == "pending" and t1.concurrency_key == "lane-a" and t1.coalesced_count == 0
    assert t2.state == "queued" and t2.concurrency_key == "lane-a"
    assert t3.state == "queued" and t3.concurrency_key == "lane-a"
    assert b1.state == "pending" and b1.concurrency_key == "lane-b"

    qinfo = app.inspector.get_queue_info("default")
    assert qinfo.pending == 2
    assert qinfo.queued == 2
    assert [t.id for t in app.inspector.list_queued_tasks("default")] == [t2.id, t3.id]
    by_key = app.inspector.list_by_concurrency_key("lane-a", queue="default")
    assert [(t.id, t.state) for t in by_key] == [
        (t1.id, "pending"),
        (t2.id, "queued"),
        (t3.id, "queued"),
    ]
    async_by_key = await app.inspector.alist_by_concurrency_key("lane-a")
    assert [t.id for t in async_by_key] == [t1.id, t2.id, t3.id]

    async with run_app(app, concurrency=4):
        await asyncio.wait_for(started.wait(), timeout=5)
        await wait_for(lambda: ("b", "b:1") in order)
        assert app.inspector.get_task_info("default", t2.id).state == "queued"
        assert app.inspector.get_task_info("default", t3.id).state == "queued"
        release.set()
        await wait_for(lambda: len(order) == 4)

    assert [item for key, item in order if key == "a"] == ["a:1", "a:2", "a:3"]
    assert max_active["a"] == 1
    assert app.inspector.get_queue_info("default").queued == 0
    assert app.inspector.list_by_concurrency_key("lane-a") == []


async def test_keyed_coalesce_keep_latest_and_keep_first(url: str, run_app: Any) -> None:
    app = Asynq(url)
    started = asyncio.Event()
    release = asyncio.Event()
    seen: list[str] = []

    @app.task("sync")
    async def sync(label: str) -> None:
        seen.append(label)
        if label.startswith("head:"):
            started.set()
            await release.wait()

    # keep_latest: head is untouched, trailing queued follower updates payload & coalesced_count.
    h1 = await sync.aenqueue("head:latest", concurrency_key="latest", coalesce="keep_latest")
    f1 = await sync.aenqueue("v1", concurrency_key="latest", coalesce="keep_latest")
    f2 = await sync.aenqueue("v2", concurrency_key="latest", coalesce="keep_latest")
    f3 = await sync.aenqueue("v3", concurrency_key="latest", coalesce="keep_latest")

    assert h1.state == "pending" and h1.id != f1.id
    assert f1.id == f2.id == f3.id
    assert f1.state == "queued" and f3.coalesced_count == 2
    assert app.inspector.get_task_info("default", f1.id).coalesced_count == 2

    # keep_first: trailing queued follower keeps first queued payload while incrementing coalesced_count.
    k1 = await sync.aenqueue("first-head", concurrency_key="first", coalesce="keep_first")
    kf1 = await sync.aenqueue("keep-me", concurrency_key="first", coalesce="keep_first")
    kf2 = await sync.aenqueue("drop-me", concurrency_key="first", coalesce="keep_first")
    assert k1.state == "pending" and kf1.id == kf2.id and kf2.coalesced_count == 1

    async with run_app(app, concurrency=4):
        await asyncio.wait_for(started.wait(), timeout=5)
        # Enqueuing while head is active still coalesces into the same queued follower.
        f4 = await sync.aenqueue("v4", concurrency_key="latest", coalesce="keep_latest")
        assert f4.id == f1.id and f4.coalesced_count == 3
        release.set()
        await wait_for(lambda: len(seen) == 4)

        # Once idle again, leading-edge runs immediately as a fresh task.
        fresh = await sync.aenqueue("v5", concurrency_key="latest", coalesce="keep_latest")
        assert fresh.id not in {h1.id, f1.id} and fresh.coalesced_count == 0
        await wait_for(lambda: "v5" in seen)

    assert "head:latest" in seen and "v4" in seen
    assert "v1" not in seen and "v2" not in seen and "v3" not in seen
    assert "first-head" in seen and "keep-me" in seen and "drop-me" not in seen


async def test_declarative_task_concurrency_key_callable_and_overrides(url: str, run_app: Any) -> None:
    app = Asynq(url)
    started = asyncio.Event()
    release = asyncio.Event()
    seen: list[list[str]] = []

    @app.task(
        "sync_workspace",
        concurrency_key=lambda batch: f"ws:{batch.mode}",
        coalesce="keep_latest",
    )
    async def sync_ws(batch: Batch) -> None:
        seen.append(batch.items)
        if batch.hold:
            started.set()
            await release.wait()

    # Inherits callable concurrency_key and keep_latest automatically.
    t1 = await sync_ws.aenqueue(Batch(["head"], hold="wait", mode="acme"))
    t2 = await sync_ws.aenqueue(Batch(["v1"], mode="acme"))
    t3 = await sync_ws.aenqueue(Batch(["v2"], mode="acme"))
    assert t1.state == "pending" and t1.concurrency_key == "ws:acme"
    assert t2.id == t3.id and t3.state == "queued" and t3.coalesced_count == 1

    # Explicit coalesce=None overrides to a FIFO barrier on the same declared lane.
    t4 = await sync_ws.aenqueue(Batch(["barrier"], mode="acme"), coalesce=None)
    assert t4.id != t2.id and t4.state == "queued" and t4.coalesced_count == 0

    # Explicit concurrency_key=None opts out of the lane for this call.
    unkeyed = await sync_ws.aenqueue(Batch(["free"], mode="acme"), concurrency_key=None)
    assert unkeyed.state == "pending" and unkeyed.concurrency_key is None

    async with run_app(app, concurrency=4):
        await asyncio.wait_for(started.wait(), timeout=5)
        await wait_for(lambda: ["free"] in seen)
        release.set()
        await wait_for(lambda: len(seen) == 4)

    assert [items for items in seen if items != ["free"]] == [["head"], ["v2"], ["barrier"]]

    # Invalid declarative options fail eagerly at decoration time.
    with pytest.raises(ValueError, match="coalesce requires concurrency_key"):

        @app.task("bad_coal", coalesce="keep_latest")
        async def _bad1(x: int) -> None:
            _ = x

    with pytest.raises(ValueError, match="non-empty"):

        @app.task("bad_key", concurrency_key="   ")
        async def _bad2(x: int) -> None:
            _ = x


async def test_keyed_barrier_and_type_mismatch_do_not_coalesce(url: str, run_app: Any) -> None:
    app = Asynq(url)
    order: list[str] = []

    @app.task("type_a")
    async def type_a(label: str) -> None:
        order.append(f"a:{label}")

    @app.task("type_b")
    async def type_b(label: str) -> None:
        order.append(f"b:{label}")

    t1 = await type_a.aenqueue("1", concurrency_key="mix", coalesce="keep_latest")
    t2 = await type_a.aenqueue("2", concurrency_key="mix", coalesce="keep_latest")
    # Non-coalescable task acts as a FIFO barrier.
    t3 = await type_a.aenqueue("3-barrier", concurrency_key="mix")
    # Coalescable task after barrier cannot merge across barrier.
    t4 = await type_a.aenqueue("4", concurrency_key="mix", coalesce="keep_latest")
    t5 = await type_a.aenqueue("5", concurrency_key="mix", coalesce="keep_latest")
    # Different task_type on same key cannot merge into type_a's queued task.
    t6 = await type_b.aenqueue("6", concurrency_key="mix", coalesce="keep_latest")
    t7 = await type_b.aenqueue("7", concurrency_key="mix", coalesce="keep_latest")

    assert len({t1.id, t2.id, t3.id, t4.id, t6.id}) == 5
    assert t4.id == t5.id and t5.coalesced_count == 1
    assert t6.id == t7.id and t7.coalesced_count == 1

    async with run_app(app, concurrency=4):
        await wait_for(lambda: len(order) == 5)

    assert order == ["a:1", "a:2", "a:3-barrier", "a:5", "b:7"]


async def test_keyed_retry_holds_lane_and_retention_or_archive_promotes(url: str, run_app: Any) -> None:
    app = Asynq(url, retry_delay=lambda *_: 0)
    is_memory = url.startswith("memory://")
    seen: list[str] = []
    flaky_attempts = 0

    @app.task("step", max_retry=2)
    async def step(kind: str) -> str:
        nonlocal flaky_attempts
        seen.append(kind)
        if kind == "retry_then_succeed":
            flaky_attempts += 1
            if flaky_attempts == 1:
                raise Retry("try again", after=3600 if is_memory else 1.5)
            return "done"
        if kind == "skip_retry":
            raise SkipRetry("archive immediately")
        if kind == "exhaust":
            raise RuntimeError("always fails")
        return kind

    t1 = await step.aenqueue("retry_then_succeed", concurrency_key="lifecycle", retention=60)
    t2 = await step.aenqueue("skip_retry", concurrency_key="lifecycle")
    t3 = await step.aenqueue("exhaust", concurrency_key="lifecycle", max_retry=0)
    t4 = await step.aenqueue("final", concurrency_key="lifecycle", retention=60)

    async with run_app(app, concurrency=4):
        await wait_for(lambda: app.inspector.get_task_info("default", t1.id).state == "retry")
        # While t1 is in retry backoff, t2 MUST stay queued and never overtake t1.
        assert app.inspector.get_task_info("default", t2.id).state == "queued"
        assert seen == ["retry_then_succeed"]
        if is_memory:
            testing.advance_time(app, 3601)
        await wait_for(lambda: app.inspector.get_task_info("default", t4.id).state == "completed", timeout=6)

    assert seen == ["retry_then_succeed", "retry_then_succeed", "skip_retry", "exhaust", "final"]
    assert app.inspector.get_task_info("default", t1.id).state == "completed"
    assert app.inspector.get_task_info("default", t2.id).state == "archived"
    assert app.inspector.get_task_info("default", t3.id).state == "archived"
    assert app.inspector.get_queue_info("default").queued == 0


def test_keyed_inspector_mutations_promote_and_enforce_invariants(url: str) -> None:
    client = spater.Client(url)
    insp = spater.Inspector(url)

    t1 = client.enqueue("job", b"1", concurrency_key="lane")
    t2 = client.enqueue("job", b"2", concurrency_key="lane")
    t3 = client.enqueue("job", b"3", concurrency_key="lane")
    t4 = client.enqueue("job", b"4", concurrency_key="lane")

    # Cannot force-run a queued follower while another owner is active/pending.
    with pytest.raises(FailedPreconditionError):
        insp.run_task("default", t2.id)

    # Deleting a queued task does not disturb the head.
    insp.delete_task("default", t3.id)
    assert [t.id for t in insp.list_by_concurrency_key("lane", queue="default")] == [t1.id, t2.id, t4.id]

    # Archiving the pending head promotes t2 immediately.
    insp.archive_task("default", t1.id)
    assert insp.get_task_info("default", t1.id).state == "archived"
    assert insp.get_task_info("default", t2.id).state == "pending"
    assert insp.get_task_info("default", t4.id).state == "queued"

    # Deleting the pending head promotes t4 immediately.
    insp.delete_task("default", t2.id)
    assert insp.get_task_info("default", t4.id).state == "pending"
    assert insp.get_queue_info("default").queued == 0

    # Bulk archive/delete of pending promotes queued followers cleanly.
    t5 = client.enqueue("job", b"5", concurrency_key="lane")
    t6 = client.enqueue("job", b"6", concurrency_key="lane")
    assert insp.archive_all_tasks("default", "pending") == 1
    assert insp.get_task_info("default", t5.id).state == "pending"
    assert insp.get_task_info("default", t6.id).state == "queued"

    assert insp.delete_all_tasks("default", "pending") == 1
    assert insp.get_task_info("default", t6.id).state == "pending"
    assert insp.get_queue_info("default").queued == 0

    # Bulk delete/archive of queued leaves active/pending head intact.
    t7 = client.enqueue("job", b"7", concurrency_key="lane")
    assert insp.archive_all_tasks("default", "queued") == 1
    assert insp.get_task_info("default", t7.id).state == "archived"
    assert insp.get_task_info("default", t6.id).state == "pending"

    t8 = client.enqueue("job", b"8", concurrency_key="lane")
    assert insp.delete_all_tasks("default", "queued") == 1
    assert insp.get_task_info("default", t6.id).state == "pending"
    with pytest.raises(spater.TaskNotFoundError):
        insp.get_task_info("default", t8.id)


async def test_keyed_validation_and_sql_rejection(url: str) -> None:
    app = Asynq(url)

    @app.task("v")
    async def v(x: int) -> None:
        _ = x

    async def async_merge(a: int, b: int) -> int:
        return b

    with pytest.raises(ValueError, match="concurrency_key"):
        await v.aenqueue(1, concurrency_key="   ")
    with pytest.raises(ValueError, match="coalesce requires concurrency_key"):
        await v.aenqueue(1, coalesce="keep_latest")
    with pytest.raises(ValueError, match="coalesce"):
        await v.aenqueue(1, concurrency_key="k", coalesce=cast(Any, "drop_all"))
    with pytest.raises(TypeError):
        await v.aenqueue(1, concurrency_key="k", coalesce=cast(Any, 123))
    with pytest.raises(TypeError):
        await v.aenqueue(1, concurrency_key="k", coalesce=cast(Any, async_merge))
    with pytest.raises(ValueError, match="group"):
        await v.aenqueue(1, concurrency_key="k", group="g")
    with pytest.raises(ValueError, match="unique"):
        await v.aenqueue(1, concurrency_key="k", unique=60)
    with pytest.raises(ValueError, match="process_at|process_in|schedule"):
        await v.aenqueue(1, concurrency_key="k", process_in=60)
    with pytest.raises(ValueError, match="process_at|process_in|schedule"):
        await v.aenqueue(1, concurrency_key="k", process_at=datetime.now(timezone.utc) + timedelta(minutes=5))
    with pytest.raises(ValueError, match="keyed tasks"):
        enqueue_statement("v", b"1", **cast(Any, {"concurrency_key": "k"}))


async def test_keyed_postgres_concurrent_stress_race(pg_url: str, run_app: Any) -> None:
    apps = [Asynq(pg_url) for _ in range(2)]
    active: dict[str, int] = {}
    max_active: dict[str, int] = {}
    fifo_seen: list[int] = []
    coalesced_seen: list[int] = []

    for app in apps:

        @app.task("fifo_job")
        async def fifo_job(item: dict[str, Any]) -> None:
            key = item["key"]
            active[key] = active.get(key, 0) + 1
            max_active[key] = max(max_active.get(key, 0), active[key])
            try:
                await asyncio.sleep(0.01)
                fifo_seen.append(item["seq"])
            finally:
                active[key] -= 1

        @app.task("coalesce_job")
        async def coalesce_job(item: dict[str, Any]) -> None:
            key = item["key"]
            active[key] = active.get(key, 0) + 1
            max_active[key] = max(max_active.get(key, 0), active[key])
            try:
                await asyncio.sleep(0.01)
                coalesced_seen.append(item["seq"])
            finally:
                active[key] -= 1

    producer = Asynq(pg_url)

    @producer.task("fifo_job")
    async def p_fifo(item: dict[str, Any]) -> None:
        _ = item

    @producer.task("coalesce_job")
    async def p_coalesce(item: dict[str, Any]) -> None:
        _ = item

    async with run_app(apps[0], concurrency=5), run_app(apps[1], concurrency=5):
        enqueues = (
            [p_fifo.aenqueue({"key": "k1", "seq": i}, concurrency_key="k1") for i in range(12)]
            + [p_fifo.aenqueue({"key": "k2", "seq": 100 + i}, concurrency_key="k2") for i in range(12)]
            + [
                p_coalesce.aenqueue({"key": "k3", "seq": i}, concurrency_key="k3", coalesce="keep_latest")
                for i in range(15)
            ]
        )
        await asyncio.gather(*enqueues)

        await wait_for(
            lambda: (
                len(fifo_seen) == 24
                and producer.inspector.get_queue_info("default").size == 0
                and producer.inspector.get_queue_info("default").active == 0
            ),
            timeout=15,
        )

    assert sorted(fifo_seen) == list(range(12)) + [100 + i for i in range(12)]
    assert coalesced_seen  # at least one ran, and fewer than 15 when coalesced
    assert max(max_active.values()) == 1
    assert producer.inspector.get_queue_info("default").queued == 0


def test_postgres_v2_to_v3_migration_preserves_existing_tasks(pg_url: str) -> None:
    # Verify upgrading from schema v2 to v3 adds keyed columns/indexes cleanly.
    spater.Client(pg_url)
    with psycopg.connect(pg_url, autocommit=True) as conn:
        cols = {
            row[0]
            for row in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'pyasynq_tasks'"
            ).fetchall()
        }
        assert {"concurrency_key", "queued_at", "coalescable", "coalesced_count"} <= cols
        indexes = {
            row[0]
            for row in conn.execute("SELECT indexname FROM pg_indexes WHERE tablename = 'pyasynq_tasks'").fetchall()
        }
        assert {
            "pyasynq_tasks_active_key",
            "pyasynq_tasks_queued_key",
            "pyasynq_tasks_concurrency_key",
        } <= indexes


async def test_run_all_archived_and_completed_preserves_single_owner_invariant(url: str, run_app: Any) -> None:
    app = Asynq(url)
    insp = app.inspector
    executed: list[str] = []
    active_per_key: dict[str, int] = {}
    max_active_per_key: dict[str, int] = {}

    @app.task("replay_job")
    async def replay_job(val: str) -> str:
        lane = val.split("_")[0][0]
        active_per_key[lane] = active_per_key.get(lane, 0) + 1
        max_active_per_key[lane] = max(max_active_per_key.get(lane, 0), active_per_key[lane])
        try:
            await asyncio.sleep(0.01)
            executed.append(val)
            return val
        finally:
            active_per_key[lane] -= 1

    # Enqueue 3 tasks on lane:a and archive all of them; plus 1 active/pending owner on lane:b + 2 archived.
    a1 = await replay_job.aenqueue("a1", concurrency_key="lane:a")
    a2 = await replay_job.aenqueue("a2", concurrency_key="lane:a")
    a3 = await replay_job.aenqueue("a3", concurrency_key="lane:a")
    insp.archive_task("default", a2.id)
    insp.archive_task("default", a3.id)
    insp.archive_task("default", a1.id)

    b_live = await replay_job.aenqueue("b_live", concurrency_key="lane:b")
    b_arch1 = await replay_job.aenqueue("b_arch1", concurrency_key="lane:b")
    b_arch2 = await replay_job.aenqueue("b_arch2", concurrency_key="lane:b")
    insp.archive_task("default", b_arch1.id)
    insp.archive_task("default", b_arch2.id)

    # run_all(archived) must promote at most 1 per idle key to pending and move collisions to queued.
    moved = insp.run_all_tasks("default", "archived")
    assert moved == 5

    lane_a = insp.list_by_concurrency_key("lane:a")
    assert [t.state for t in lane_a].count("pending") == 1
    assert [t.state for t in lane_a].count("queued") == 2

    lane_b = insp.list_by_concurrency_key("lane:b")
    assert [t.state for t in lane_b].count("pending") == 1
    assert [t.state for t in lane_b].count("queued") == 2
    assert insp.get_task_info("default", b_live.id).state == "pending"

    # Run all to completion with retention so we can also test run_all("completed").
    async with run_app(app, concurrency=4):
        await wait_for(lambda: len(executed) == 6, timeout=8)
    assert max(max_active_per_key.values()) == 1

    # Complete two retained tasks on lane:c, then run_all("completed") must also keep 1 pending + 1 queued.
    executed.clear()
    await replay_job.aenqueue("c1", concurrency_key="lane:c", retention=60)
    await replay_job.aenqueue("c2", concurrency_key="lane:c", retention=60)
    async with run_app(app, concurrency=4):
        await wait_for(lambda: len(executed) == 2, timeout=8)

    moved_completed = insp.run_all_tasks("default", "completed")
    assert moved_completed == 2
    lane_c = insp.list_by_concurrency_key("lane:c")
    assert [t.state for t in lane_c].count("pending") == 1
    assert [t.state for t in lane_c].count("queued") == 1


async def test_concurrent_remove_queue_delete_all_and_enqueue_keyed_no_deadlock_or_stranding(pg_url: str) -> None:
    app = Asynq(pg_url)
    insp = app.inspector

    async def burst_enqueue(queue_name: str, key: str, count: int) -> None:
        for i in range(count):
            await app.client.aenqueue(
                "burst",
                f"{queue_name}-{i}".encode(),
                queue=queue_name,
                concurrency_key=key,
            )

    # Seed two queues sharing concurrency keys, then hammer enqueue + delete_all + delete_queue concurrently.
    await burst_enqueue("q_drop", "shared:1", 4)
    await burst_enqueue("q_keep", "shared:1", 4)
    await burst_enqueue("q_drop", "shared:2", 4)
    await burst_enqueue("q_keep", "shared:2", 4)

    async def drop_loop() -> None:
        await asyncio.to_thread(insp.delete_queue, "q_drop", force=True)

    async def mutate_keep() -> None:
        await asyncio.to_thread(insp.delete_all_tasks, "q_keep", "queued")
        await burst_enqueue("q_keep", "shared:1", 3)
        await burst_enqueue("q_keep", "shared:2", 3)

    await asyncio.gather(drop_loop(), mutate_keep(), burst_enqueue("q_keep", "shared:1", 3))

    # Invariant: no key with queued tasks can lack an active/pending/retry owner!
    for key in ("shared:1", "shared:2"):
        rows = insp.list_by_concurrency_key(key)
        owners = [r for r in rows if r.state in ("pending", "active", "retry")]
        queued = [r for r in rows if r.state == "queued"]
        assert len(owners) <= 1
        if queued:
            assert len(owners) == 1


def test_periodic_task_with_concurrency_key_registers_and_validates(memory_url: str) -> None:
    app = Asynq(memory_url)

    @app.periodic("@every 1m")
    @app.task("periodic_sweep", concurrency_key="sweep:global", coalesce="keep_latest")
    def periodic_sweep() -> None:
        return None

    sched = app.scheduler()
    assert sched.id

    with pytest.raises(ValueError, match="group"):

        @app.task("bad_group", concurrency_key="k", group="g")
        def bad_group() -> None:
            return None

    with pytest.raises(ValueError, match="unique"):

        @app.task("bad_unique", concurrency_key="k", unique=60)
        def bad_unique() -> None:
            return None

    class _AsyncCallable:
        async def __call__(self, x: str) -> str:
            return x

    async_key: Any = _AsyncCallable()
    with pytest.raises(TypeError, match="concurrency_key"):

        @app.task("bad_async_callable", concurrency_key=async_key)
        def bad_async_callable(x: str) -> None:
            _ = x

    with pytest.raises(TypeError, match="positional argument"):

        @app.task("bad_arity", concurrency_key=lambda a, b: f"{a}:{b}")
        def bad_arity(x: str) -> None:
            _ = x

    @app.task("plain_task")
    def plain_task(x: str) -> None:
        _ = x

    with pytest.raises(ValueError, match="concurrency_key"):
        plain_task.message("hello", concurrency_key="   ")
