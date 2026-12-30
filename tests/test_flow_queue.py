"""DAG deliveries through real Asynq workers and their delayed/recovery queues."""

from __future__ import annotations

import asyncio
import sys
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from conftest import FAST, wait_for
from spater import Asynq, Context, HandlerNotFound, Retry, TaskContext
from spater._core import Broker
from spater.flow import Builder, FlowQueue, Job, PerStep, Ref, RunExistsError
from spater.testing import advance_time


@dataclass
class Request:
    seconds: int


@dataclass
class Run:
    id: str
    key: str


def run_info(ctx: Context) -> Run:
    return Run(ctx.run_id, ctx.idempotency_key)


seen: list[tuple[str, str]] = []


def begin(run: Run) -> None:
    seen.append((run.id, "begin"))


def delay(request: Request) -> timedelta:
    return timedelta(seconds=request.seconds)


def finish(run: Run) -> str:
    seen.append((run.id, "finish"))
    return run.id


@Job.define("queued_timer", provides=[PerStep(run_info)])
def TIMER(f: Builder, req: Ref[Request]) -> Ref[str]:
    started = f.step(begin)
    waited = f.sleep(delay, req, after=started)
    return f.step(finish, after=waited)


@pytest.fixture(params=["memory_url", "pg_url"], ids=["memory", "postgres"])
def flow_url(request):
    return request.getfixturevalue(request.param)


async def test_timer_releases_worker_and_resumes_in_restarted_worker(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [TIMER])
    is_memory = flow_url.startswith("memory://")
    seconds = 86400 if is_memory else 2
    if is_memory:
        advance_time(app, 600)
    run_id = await queue.enqueue(TIMER, Request(seconds))
    try:
        async with run_app(app, concurrency=1) as worker:
            await wait_for(lambda: app.inspector.list_scheduled_tasks("default") and worker.active_count == 0)
            assert [phase for observed, phase in seen if observed == run_id] == ["begin"]
    finally:
        await queue.aclose()

    if is_memory:
        advance_time(app, seconds + 1)
    replacement = Asynq(flow_url)
    resumed = FlowQueue(replacement, [TIMER])
    try:
        async with run_app(replacement, concurrency=1):
            await wait_for(lambda: (run_id, "finish") in seen, timeout=6)
        assert [phase for observed, phase in seen if observed == run_id] == ["begin", "finish"]
    finally:
        await resumed.aclose()


async def test_early_wakeup_honors_the_original_due_time(memory_url, run_app):
    app = Asynq(memory_url)
    queue = FlowQueue(app, [TIMER])
    run_id = await queue.enqueue(TIMER, Request(3600))
    try:
        async with run_app(app):
            [original] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
            advance_time(app, 1800)
            app.inspector.run_task("default", original.id)
            [next_wakeup] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
            assert next_wakeup.id != original.id
            assert abs((next_wakeup.next_process_at - original.next_process_at).total_seconds()) <= 1
            assert (run_id, "finish") not in seen
            advance_time(app, 1801)
            await wait_for(lambda: (run_id, "finish") in seen)
    finally:
        await queue.aclose()


async def test_enqueue_duplicate_policies_and_cancel(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [TIMER])
    try:
        first = await queue.enqueue(TIMER, Request(3600), run_id="timer-dup")
        assert first == "timer-dup"
        with pytest.raises(RunExistsError):
            await queue.enqueue(TIMER, Request(3600), run_id="timer-dup")
        assert await queue.enqueue(TIMER, Request(3600), run_id="timer-dup", on_duplicate="use_existing") == "timer-dup"

        async with run_app(app):
            await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
            await queue.cancel("timer-dup")
            assert (await queue.runner.inspect("timer-dup"))["status"] == "cancelled"
            assert app.inspector.list_scheduled_tasks("default") == []
    finally:
        await queue.aclose()


async def test_expired_initial_claim_and_lost_ack_reuse_run_and_continuation(flow_url, run_app):
    app = Asynq(flow_url, retry_delay=lambda *_: 0)
    queue = FlowQueue(app, [TIMER])
    is_memory = flow_url.startswith("memory://")
    seconds = 86400 if is_memory else 3
    run_id = await queue.enqueue(TIMER, Request(seconds))

    claimed = Broker(flow_url).dequeue("default", lease=0.1)
    assert claimed and claimed[0].id == run_id
    resumed_ids: list[str] = []

    @app.middleware
    async def lose_first_ack(ctx: TaskContext, call_next: Any) -> Any:
        result = await call_next(ctx)
        if ctx.id == run_id:
            [scheduled] = app.inspector.list_scheduled_tasks("default")
            resumed_ids.append(scheduled.id)
            if len(resumed_ids) == 1:
                raise Retry("ack lost", after=0)
        return result

    try:
        async with run_app(app, concurrency=1, recoverer_interval=0.05, recoverer_skew=0):
            await wait_for(lambda: len(resumed_ids) == 2)
            assert resumed_ids[0] == resumed_ids[1]
            assert resumed_ids[0] != run_id
            assert [phase for observed, phase in seen if observed == run_id] == ["begin"]
            if is_memory:
                advance_time(app, seconds + 1)
            await wait_for(lambda: (run_id, "finish") in seen, timeout=6)
        assert [phase for observed, phase in seen if observed == run_id] == ["begin", "finish"]
    finally:
        await queue.aclose()


release_effect: dict[str, asyncio.Event] = {}


async def hold_effect(run: Run) -> str:
    seen.append((run.id, "effect"))
    await release_effect[run.id].wait()
    return run.id


async def test_stale_wakes_cannot_take_over_an_active_successor(flow_url, run_app):
    @Job.define("stale_wake", provides=[PerStep(run_info)])
    def job(f: Builder, req: Ref[Request]) -> Ref[str]:
        waited = f.sleep(delay, req)
        return f.step(hold_effect, after=waited)

    app = Asynq(flow_url)
    queue = FlowQueue(app, [job])
    is_memory = flow_url.startswith("memory://")
    run_id = await queue.enqueue(job, Request(3600 if is_memory else 2))
    first = app.inspector.get_task_info("default", run_id)
    assert first.timeout == timedelta(days=1) and first.max_retry == 3
    release = release_effect[run_id] = asyncio.Event()
    acknowledgements: list[str] = []

    @app.middleware
    async def observe_ack(ctx: TaskContext, call_next: Any) -> Any:
        result = await call_next(ctx)
        acknowledgements.append(ctx.id)
        return result

    try:
        async with run_app(app, concurrency=3):
            try:
                [second] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
                app.inspector.run_task("default", second.id)
                [third] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
                assert third.id != second.id
                if is_memory:
                    advance_time(app, 3601)
                await wait_for(lambda: (run_id, "effect") in seen and app.inspector.get_queue_info("default").size == 1)
                for replay in (first, second):
                    await app.client.aenqueue(replay.type, replay.payload, task_id=replay.id)
                await wait_for(
                    lambda: (
                        all(acknowledgements.count(old.id) == 2 for old in (first, second))
                        or seen.count((run_id, "effect")) > 1
                    )
                )
                assert seen.count((run_id, "effect")) == 1
                assert third.id not in acknowledgements
                assert (await queue.runner.inspect(run_id))["status"] == "running"
            finally:
                release.set()
            await wait_for(lambda: third.id in acknowledgements)
        assert (await queue.runner.inspect(run_id))["status"] == "succeeded"
    finally:
        release_effect.pop(run_id, None)
        await queue.aclose()


async def test_retry_after_wake_publish_fails_recovers_the_timer(memory_url, run_app):
    app = Asynq(memory_url, retry_delay=lambda *_: 0)
    queue = FlowQueue(app, [TIMER])
    run_id = await queue.enqueue(TIMER, Request(3600))
    publishes = 0

    @app.before_enqueue
    def drop_first_publish(name: str, headers: dict[str, str]) -> None:
        nonlocal publishes
        publishes += 1
        if publishes == 1:
            raise ConnectionError("failed before publishing the wake")

    try:
        async with run_app(app):
            await wait_for(lambda: publishes == 2 and app.inspector.list_scheduled_tasks("default"))
            assert [phase for observed, phase in seen if observed == run_id] == ["begin"]
            advance_time(app, 3601)
            await wait_for(lambda: (run_id, "finish") in seen)
        assert (await queue.runner.inspect(run_id))["status"] == "succeeded"
    finally:
        await queue.aclose()


async def test_delivery_rejects_worker_with_incompatible_job_version(memory_url, run_app):
    producer = Asynq(memory_url)
    original = FlowQueue(producer, [TIMER])
    run_id = await original.enqueue(TIMER, Request(60))
    worker_app = Asynq(memory_url)

    @Job.define(TIMER.name)
    def changed(f: Builder, req: Ref[Request]) -> None:
        f.sleep(timedelta(seconds=1))

    destination = FlowQueue(worker_app, [changed])
    failures = []

    @worker_app.on_error
    def failed(ctx: TaskContext, exc: BaseException) -> None:
        failures.append((ctx.id, exc))

    try:
        async with run_app(worker_app):
            await wait_for(lambda: failures)
        assert failures[0][0] == run_id
        assert isinstance(failures[0][1], HandlerNotFound)
        assert TIMER.version in str(failures[0][1])
        assert all(observed != run_id for observed, _ in seen)
    finally:
        await destination.aclose()
        await original.aclose()


inflight_keys: dict[str, list[str]] = {}


async def interrupt_once(run: Run) -> str:
    keys = inflight_keys.setdefault(run.id, [])
    keys.append(run.key)
    if len(keys) == 1:
        await asyncio.Event().wait()
    return run.id


async def test_shutdown_mid_step_replays_only_the_uncommitted_node(flow_url, run_app):
    @Job.define("interrupted", provides=[PerStep(run_info)])
    def job(f: Builder) -> Ref[str]:
        started = f.step(begin)
        return f.step(interrupt_once, after=started)

    original_app = Asynq(flow_url)
    original = FlowQueue(original_app, [job])
    run_id = await original.enqueue(job)
    try:
        async with run_app(original_app, shutdown_timeout=0.1):
            await wait_for(lambda: run_id in inflight_keys)
    finally:
        await original.aclose()

    next_app = Asynq(flow_url)
    next_queue = FlowQueue(next_app, [job])
    try:
        async with run_app(next_app):
            await wait_for(lambda: len(inflight_keys[run_id]) == 2)
        keys = inflight_keys.pop(run_id)
        assert keys[0] == keys[1]
        assert [phase for observed, phase in seen if observed == run_id] == ["begin"]
    finally:
        await next_queue.aclose()


@dataclass
class CrashPoint:
    directory: str
    boundary: str


def committed_step(probe: CrashPoint) -> None:
    with (Path(probe.directory) / "effects").open("a") as stream:
        stream.write("committed\n")


async def external_write(probe: CrashPoint, run: Run) -> str:
    path = Path(probe.directory)
    with (path / "effects").open("a") as stream:
        stream.write(f"write {run.key}\n")
    if probe.boundary == "in_step" and not (path / "killed").exists():
        (path / "ready").touch()
        await asyncio.Event().wait()
    return run.id


@Job.define("crash", provides=[PerStep(run_info)])
def CRASH_JOB(f: Builder, probe: Ref[CrashPoint]) -> Ref[str]:
    committed = f.step(committed_step, probe)
    return f.step(external_write, probe, after=committed)


async def _serve_crash_worker(url: str, directory: str) -> None:
    app = Asynq(url)
    queue = FlowQueue(app, [CRASH_JOB])

    @app.middleware
    async def before_ack(ctx: TaskContext, call_next: Any) -> Any:
        result = await call_next(ctx)
        (Path(directory) / "ready").touch()
        await asyncio.Event().wait()
        return result

    try:
        await app.arun_worker(**{**FAST, "lease_duration": 1.0})
    finally:
        await queue.aclose()


@pytest.mark.parametrize("boundary", ["in_step", "after_commit"])
async def test_postgres_worker_process_kill_on_either_side_of_commit(pg_url, run_app, tmp_path, boundary):
    app = Asynq(pg_url, retry_delay=lambda *_: 0)
    queue = FlowQueue(app, [CRASH_JOB])
    run_id = await queue.enqueue(CRASH_JOB, CrashPoint(str(tmp_path), boundary))
    script = (
        "import asyncio, sys; sys.path.insert(0, sys.argv[1]); "
        "from test_flow_queue import _serve_crash_worker; "
        "asyncio.run(_serve_crash_worker(sys.argv[2], sys.argv[3]))"
    )
    child = await asyncio.create_subprocess_exec(
        sys.executable, "-c", script, str(Path(__file__).parent), pg_url, str(tmp_path)
    )
    try:
        await wait_for(lambda: (tmp_path / "ready").exists() or child.returncode is not None, timeout=15)
        assert child.returncode is None
    finally:
        if child.returncode is None:
            child.kill()
        await child.wait()
    (tmp_path / "killed").touch()

    try:
        async with run_app(app, recoverer_interval=0.05, recoverer_skew=0):
            await wait_for(lambda: app.inspector.get_queue_info("default").size == 0, timeout=10)
        row = await queue.runner.inspect(run_id)
        assert row["status"] == "succeeded"
        assert {attempt["node_id"] for attempt in row["attempts"]} == {"committed_step", "external_write"}
        effects = (tmp_path / "effects").read_text().splitlines()
        assert effects[0] == "committed"
        assert len(effects) == (3 if boundary == "in_step" else 2)
        assert effects[1].startswith("write ") and all(line == effects[1] for line in effects[1:])
    finally:
        await queue.aclose()


async def test_enqueue_validates_input_before_publishing(memory_url):
    app = Asynq(memory_url)
    queue = FlowQueue(app, [TIMER])
    try:
        with pytest.raises(ValueError):
            await queue.enqueue(TIMER, cast(Any, {"seconds": 1}))
        assert app.inspector.queues() == []
    finally:
        await queue.aclose()


def requests(request: Request) -> list[Request]:
    return [request]


async def never_complete(run: Run) -> str:
    seen.append((run.id, "blocked"))
    await asyncio.Event().wait()
    return run.id


async def wait_terminal(store, run_id):
    for _ in range(200):
        try:
            row = await store.get(run_id)
        except KeyError:
            row = {}
        if row.get("status") in ("failed", "succeeded", "cancelled"):
            return row
        await asyncio.sleep(0.03)
    pytest.fail("worker did not reconcile archived delivery")


async def test_deadline_archival_terminalizes_mapped_tree(flow_url, run_app):
    @Job.define("blocked_child", provides=[PerStep(run_info)])
    def child(f: Builder, req: Ref[Request]) -> Ref[str]:
        return f.step(never_complete)

    @Job.define("blocked_parent")
    def parent(f: Builder, req: Ref[Request]) -> None:
        reqs = f.step(requests, req)
        f.map(child, reqs)

    app = Asynq(flow_url, retry_delay=lambda *_: 0)
    queue = FlowQueue(app, [parent], delivery_timeout=2, delivery_max_retry=1)
    run_id = await queue.enqueue(parent, Request(0))
    try:
        async with run_app(app, health_check_interval=0.05):
            row = await wait_terminal(queue.runner.store, run_id)
        assert row["status"] == "failed"
        assert row["node_id"] == "$delivery" and row["failure_kind"] == "delivery"
        assert "deadline exceeded" in row["error"]
        assert run_id in row["error"]
        archived = app.inspector.get_task_info("default", run_id)
        assert archived.state == "archived" and archived.retried == 1
        parent_row = await queue.runner.inspect(run_id)
        map_attempts = [a for a in parent_row["attempts"] if a["node_id"] == "map_blocked_child"]
        assert [a["status"] for a in map_attempts] == ["cancelled"]
        [child_row] = parent_row["children"]
        child_row = await queue.runner.inspect(child_row["id"])
        assert child_row["status"] == "cancelled"
        assert [a["status"] for a in child_row["attempts"]] == ["cancelled"]
        assert seen.count((child_row["id"], "blocked")) == 2
    finally:
        await queue.aclose()


async def test_lease_recovery_archives_unhandled_wake(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [TIMER], delivery_max_retry=0)
    run_id = await queue.enqueue(TIMER, Request(300))
    try:
        async with run_app(app):
            [wake] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
        app.inspector.run_task("default", wake.id)
        claim = Broker(flow_url).dequeue("default", lease=0.1)
        assert claim and claim[0].id == wake.id
        async with run_app(app, recoverer_interval=0.05, recoverer_skew=0):
            await wait_for(lambda: app.inspector.get_task_info("default", wake.id).state == "archived")
        row = await queue.runner.inspect(run_id)
        assert row["status"] == "failed" and "lease expired" in row["error"]
        assert wake.id in row["error"]
        assert (run_id, "finish") not in seen
    finally:
        await queue.aclose()


@pytest.mark.parametrize("published", [False, True])
async def test_exhausted_publisher_only_fails_unpublished_wake(flow_url, run_app, published):
    producer = Asynq(flow_url)
    queue = FlowQueue(producer, [TIMER], delivery_timeout=53, delivery_max_retry=0)
    run_id = await queue.enqueue(TIMER, Request(300))
    app = Asynq(flow_url)
    destination = FlowQueue(app, [TIMER])
    if published:

        @app.middleware
        async def lose_ack(ctx: TaskContext, call_next: Any) -> Any:
            await call_next(ctx)
            raise RuntimeError("lost ack")
    else:

        @app.before_enqueue
        def lose_wake(name: str, headers: dict[str, str]) -> None:
            raise RuntimeError("lost publish")

    try:
        async with run_app(app, health_check_interval=0.05):
            await wait_for(lambda: app.inspector.get_task_info("default", run_id).state == "archived")
            if published:
                [wake] = app.inspector.list_scheduled_tasks("default")
                assert wake.timeout == timedelta(seconds=53) and wake.max_retry == 0
                assert (await destination.runner.inspect(run_id))["status"] == "running"
            else:
                row = await wait_terminal(destination.runner.store, run_id)
                assert row["status"] == "failed" and "lost publish" in row["error"]
    finally:
        await destination.aclose()
        await queue.aclose()


async def test_deleted_wake_reports_missing_delivery(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [TIMER])
    run_id = await queue.enqueue(TIMER, Request(300))
    try:
        async with run_app(app):
            [wake] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
        app.inspector.delete_task("default", wake.id)
        row = await queue.runner.inspect(run_id)
        assert row["status"] == "failed"
        assert wake.id in row["error"] and "missing" in row["error"]
    finally:
        await queue.aclose()


async def test_publisher_ack_between_inspector_reads_preserves_wake(flow_url, run_app, monkeypatch):
    from spater import TaskNotFoundError
    from spater.inspector import Inspector

    app = Asynq(flow_url)
    queue = FlowQueue(app, [TIMER])
    run_id = await queue.enqueue(TIMER, Request(300))
    publishing, release = asyncio.Event(), asyncio.Event()
    enqueue = queue._task.aenqueue

    async def hold_publish(*args, **kwargs):
        publishing.set()
        await release.wait()
        return await enqueue(*args, **kwargs)

    monkeypatch.setattr(queue._task, "aenqueue", hold_publish)
    try:
        async with run_app(app):
            try:
                await asyncio.wait_for(publishing.wait(), 5)
                assert (await queue.runner.inspect(run_id))["status"] == "running"
                inspect_task = Inspector.aget_task_info

                async def publish_after_missing(self, name, task_id):
                    try:
                        return await inspect_task(self, name, task_id)
                    except TaskNotFoundError:
                        if not release.is_set():
                            release.set()
                            await wait_for(lambda: app.inspector.get_queue_info("default").active == 0)
                        raise

                monkeypatch.setattr(Inspector, "aget_task_info", publish_after_missing)
                row = await queue.runner.inspect(run_id)
                assert release.is_set() and row["status"] == "running"
                [wake] = app.inspector.list_scheduled_tasks("default")
                assert wake.id == row["delivery"]["expected"]
            finally:
                release.set()
    finally:
        await queue.aclose()


async def test_archive_observer_cannot_fail_replacement_driver(flow_url, run_app):
    from spater.flow._run_store import ObsoleteDelivery
    from spater.flow._runner import Parked

    app = Asynq(flow_url)
    queue = FlowQueue(app, [TIMER])
    run_id = await queue.enqueue(TIMER, Request(300))
    try:
        async with run_app(app):
            [wake] = await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
        app.inspector.archive_task("default", wake.id)
        stale = await queue.runner.store.delivery_watch(run_id)
        assert stale and stale.expected == wake.id
        assert isinstance(await queue.runner.deliver(TIMER, run_id), Parked)
        await queue.runner.store.fail_delivery(stale, "archived before replacement")
        replay = await queue.runner.deliver(TIMER, run_id, delivery_id=wake.id, next_delivery_id="obsolete")
        assert isinstance(replay, ObsoleteDelivery)
        assert (await queue.runner.inspect(run_id))["status"] == "running"
    finally:
        await queue.aclose()


async def test_queue_forwards_middleware_and_on_error(flow_url, run_app):
    from spater.flow import StepCall, StepNext

    def explode(req: Request) -> None:
        raise RuntimeError(f"failed-{req.seconds}")

    @Job.define("failing_queued")
    def job(f: Builder, req: Ref[Request]) -> None:
        f.step(explode, req, meta={"pool": "heavy"})

    app = Asynq(flow_url)
    queue = FlowQueue(app, [job])
    observed_mw: list[tuple[str, dict[str, Any]]] = []
    observed_err: list[tuple[str, str]] = []

    @queue.middleware
    async def track(call: StepCall, call_next: StepNext) -> Any:
        observed_mw.append((call.node_id, dict(call.meta)))
        return await call_next(call)

    @queue.on_error
    def record_err(call: StepCall, exc: BaseException) -> None:
        observed_err.append((call.node_id, str(exc)))

    run_id = await queue.enqueue(job, Request(9))
    try:
        async with run_app(app):
            row = await wait_terminal(queue.runner.store, run_id)
        assert row["status"] == "failed"
        assert observed_mw == [("explode", {"pool": "heavy"})]
        assert observed_err == [("explode", "failed-9")]
    finally:
        await queue.aclose()


async def test_cancel_active_run_does_not_fail_precondition(memory_url, run_app):
    started = asyncio.Event()

    async def block_forever(req: Request) -> None:
        started.set()
        await asyncio.sleep(req.seconds)

    @Job.define("active_cancel_job")
    def job(f: Builder, req: Ref[Request]) -> None:
        f.step(block_forever, req)

    app = Asynq(memory_url)
    queue = FlowQueue(app, [job])
    run_id = await queue.enqueue(job, Request(60))
    try:
        async with run_app(app):
            await asyncio.wait_for(started.wait(), timeout=5.0)
            await queue.cancel(run_id)
            row = await wait_terminal(queue.runner.store, run_id)
        assert row["status"] == "cancelled"
    finally:
        await queue.aclose()


@dataclass
class Batch:
    items: list[str]
    hold: str = ""
    fail: bool = False


batch_events: dict[str, tuple[asyncio.Event, asyncio.Event]] = {}
batch_runs: list[tuple[str, list[str]]] = []
active_per_key: dict[str, int] = {}
max_active_per_key: dict[str, int] = {}


async def process_batch(batch: Batch, run: Run) -> list[str]:
    lane = batch.hold or "default"
    active_per_key[lane] = active_per_key.get(lane, 0) + 1
    max_active_per_key[lane] = max(max_active_per_key.get(lane, 0), active_per_key[lane])
    try:
        batch_runs.append((run.id, list(batch.items)))
        if batch.hold and batch.hold in batch_events:
            entered, release = batch_events[batch.hold]
            entered.set()
            await release.wait()
        if batch.fail:
            raise RuntimeError("boom")
        return list(batch.items)
    finally:
        active_per_key[lane] -= 1


@Job.define("keyed_batch", provides=[PerStep(run_info)])
def BATCH_JOB(f: Builder, batch: Ref[Batch]) -> Ref[list[str]]:
    return f.step(process_batch, batch)


def merge_batches(queued: Batch, incoming: Batch) -> Batch:
    return Batch(
        items=list(dict.fromkeys([*queued.items, *incoming.items])),
        hold=incoming.hold or queued.hold,
        fail=queued.fail or incoming.fail,
    )


async def test_keyed_fifo_serializes_per_key_and_runs_other_keys_in_parallel(flow_url, run_app):
    batch_runs.clear()
    active_per_key.clear()
    max_active_per_key.clear()
    hold_key = "fifo-key-a"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[hold_key] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(app, [BATCH_JOB])
    try:
        r1 = await queue.enqueue(BATCH_JOB, Batch(["a1"], hold=hold_key), concurrency_key=hold_key)
        r2 = await queue.enqueue(BATCH_JOB, Batch(["a2"]), concurrency_key=hold_key)
        r3 = await queue.enqueue(BATCH_JOB, Batch(["a3"]), concurrency_key=hold_key)
        other = await queue.enqueue(BATCH_JOB, Batch(["b1"]), concurrency_key="fifo-key-b")

        assert (await queue.runner.inspect(r1))["status"] == "running"
        assert (await queue.runner.inspect(r2))["status"] == "queued"
        assert (await queue.runner.inspect(r3))["status"] == "queued"
        assert (await queue.runner.inspect(other))["status"] == "running"

        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            # Independent concurrency key finishes immediately while key-a is blocked.
            other_row = await wait_terminal(queue.runner.store, other)
            assert other_row["status"] == "succeeded"
            assert (await queue.runner.inspect(r2))["status"] == "queued"
            assert (await queue.runner.inspect(r3))["status"] == "queued"
            release.set()
            for rid in (r1, r2, r3):
                row = await wait_terminal(queue.runner.store, rid)
                assert row["status"] == "succeeded"

        key_a_order = [items for rid, items in batch_runs if rid in {r1, r2, r3}]
        assert key_a_order == [["a1"], ["a2"], ["a3"]]
        assert max_active_per_key.get(hold_key, 0) == 1
    finally:
        batch_events.pop(hold_key, None)
        await queue.aclose()


async def test_keyed_coalesce_merges_queued_follower_and_runs_leading_edge(flow_url, run_app):
    batch_runs.clear()
    hold_key = "coalesce-key"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[hold_key] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(app, [BATCH_JOB])
    try:
        r1 = await queue.enqueue(
            BATCH_JOB, Batch(["a"], hold=hold_key), concurrency_key=hold_key, coalesce=merge_batches
        )
        r2 = await queue.enqueue(BATCH_JOB, Batch(["b"]), concurrency_key=hold_key, coalesce=merge_batches)
        r3 = await queue.enqueue(BATCH_JOB, Batch(["c"]), concurrency_key=hold_key, coalesce=merge_batches)
        r4 = await queue.enqueue(BATCH_JOB, Batch(["b", "d"]), concurrency_key=hold_key, coalesce=merge_batches)

        assert r2 != r1 and r2 == r3 == r4
        queued = await queue.runner.inspect(r2)
        assert queued["status"] == "queued"
        assert queued["coalesced_count"] == 2
        assert queued["input"]["value"]["items"] == ["b", "c", "d"]

        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            # Another enqueue while r1 is actively running still coalesces into r2.
            r5 = await queue.enqueue(BATCH_JOB, Batch(["e"]), concurrency_key=hold_key, coalesce=merge_batches)
            assert r5 == r2
            release.set()
            row1 = await wait_terminal(queue.runner.store, r1)
            row2 = await wait_terminal(queue.runner.store, r2)
            assert row1["status"] == "succeeded" and row2["status"] == "succeeded"
            assert row2["result"]["value"] == ["b", "c", "d", "e"]

            # Once idle again, a new enqueue starts immediately on the leading edge.
            r6 = await queue.enqueue(BATCH_JOB, Batch(["f"]), concurrency_key=hold_key, coalesce=merge_batches)
            assert r6 not in {r1, r2}
            row6 = await wait_terminal(queue.runner.store, r6)
            assert row6["status"] == "succeeded" and row6["result"]["value"] == ["f"]

        observed = [items for rid, items in batch_runs if rid in {r1, r2, r6}]
        assert observed == [["a"], ["b", "c", "d", "e"], ["f"]]
    finally:
        batch_events.pop(hold_key, None)
        await queue.aclose()


async def test_keyed_parked_run_holds_key_until_completion(memory_url, run_app):
    app = Asynq(memory_url)
    queue = FlowQueue(app, [TIMER])
    try:
        r1 = await queue.enqueue(TIMER, Request(3600), concurrency_key="timer-lane")
        r2 = await queue.enqueue(TIMER, Request(10), concurrency_key="timer-lane")
        async with run_app(app, concurrency=2):
            await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
            assert (await queue.runner.inspect(r1))["status"] == "running"
            assert (await queue.runner.inspect(r2))["status"] == "queued"

            advance_time(app, 3601)
            row1 = await wait_terminal(queue.runner.store, r1)
            assert row1["status"] == "succeeded"
            await wait_for(lambda: app.inspector.list_scheduled_tasks("default"))
            assert (await queue.runner.inspect(r2))["status"] == "running"

            advance_time(app, 11)
            row2 = await wait_terminal(queue.runner.store, r2)
            assert row2["status"] == "succeeded"
    finally:
        await queue.aclose()


async def test_keyed_failure_and_cancel_promote_next_run(flow_url, run_app):
    batch_runs.clear()
    hold_key = "cancel-fail-key"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[hold_key] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(app, [BATCH_JOB])
    try:
        r1 = await queue.enqueue(BATCH_JOB, Batch(["first"], hold=hold_key), concurrency_key=hold_key)
        r2 = await queue.enqueue(BATCH_JOB, Batch(["dropped"]), concurrency_key=hold_key)
        r3 = await queue.enqueue(BATCH_JOB, Batch(["fails"], fail=True), concurrency_key=hold_key)
        r4 = await queue.enqueue(BATCH_JOB, Batch(["after-failure"]), concurrency_key=hold_key)

        async with run_app(app, concurrency=2):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            # Cancel queued r2 without disturbing active r1.
            await queue.cancel(r2)
            assert (await queue.runner.inspect(r2))["status"] == "cancelled"
            assert (await queue.runner.inspect(r1))["status"] == "running"

            # Cancel active r1 -> promotes r3 (which fails) -> promotes r4 (which succeeds).
            await queue.cancel(r1)
            release.set()
            assert (await wait_terminal(queue.runner.store, r1))["status"] == "cancelled"
            assert (await wait_terminal(queue.runner.store, r3))["status"] == "failed"
            row4 = await wait_terminal(queue.runner.store, r4)
            assert row4["status"] == "succeeded" and row4["result"]["value"] == ["after-failure"]

        assert all(rid != r2 for rid, _ in batch_runs)
    finally:
        batch_events.pop(hold_key, None)
        await queue.aclose()


async def test_keyed_pending_publish_recovers_after_crash_before_broker_enqueue(flow_url, run_app):
    batch_runs.clear()
    producer_app = Asynq(flow_url)
    producer = FlowQueue(producer_app, [BATCH_JOB], delivery_timeout=77, delivery_max_retry=1)

    @producer_app.before_enqueue
    def crash_before_publish(name: str, headers: dict[str, str]) -> None:
        raise ConnectionError("broker unavailable after db commit")

    worker_app = Asynq(flow_url)
    worker_queue = FlowQueue(worker_app, [BATCH_JOB])
    try:
        with pytest.raises(ConnectionError, match="broker unavailable"):
            await producer.enqueue(BATCH_JOB, Batch(["recovered"]), concurrency_key="recover-key")

        # Producer committed the active row with pending_publish=True; inspect must NOT falsely fail it.
        active = await producer.runner.store.active_for_key("recover-key")
        assert active is not None
        r1 = active["id"]
        assert (await producer.runner.inspect(r1))["status"] == "running"

        # A second enqueue queues behind the unpublished active run.
        r2 = await producer.enqueue(BATCH_JOB, Batch(["second"]), concurrency_key="recover-key")
        assert (await producer.runner.inspect(r2))["status"] == "queued"

        # Worker reconciliation republishes r1 and drains both r1 and r2 in order.
        async with run_app(worker_app, health_check_interval=0.05):
            row1 = await wait_terminal(worker_queue.runner.store, r1)
            row2 = await wait_terminal(worker_queue.runner.store, r2)
            assert row1["status"] == "succeeded" and row1["result"]["value"] == ["recovered"]
            assert row2["status"] == "succeeded" and row2["result"]["value"] == ["second"]
    finally:
        await worker_queue.aclose()
        await producer.aclose()


async def test_keyed_archived_delivery_promotes_queued_follower(memory_url, run_app):
    producer_app = Asynq(memory_url)
    producer = FlowQueue(producer_app, [TIMER, BATCH_JOB], delivery_max_retry=0)
    worker_app = Asynq(memory_url)
    # Worker registers BATCH_JOB but NOT TIMER, so TIMER archives with HandlerNotFound.
    worker_queue = FlowQueue(worker_app, [BATCH_JOB])
    try:
        r1 = await producer.enqueue(TIMER, Request(10), concurrency_key="mixed-version-key")
        r2 = await producer.enqueue(BATCH_JOB, Batch(["ok"]), concurrency_key="mixed-version-key")

        async with run_app(worker_app, health_check_interval=0.05):
            row1 = await wait_terminal(worker_queue.runner.store, r1)
            row2 = await wait_terminal(worker_queue.runner.store, r2)
            assert row1["status"] == "failed" and row1["node_id"] == "$delivery"
            assert row2["status"] == "succeeded" and row2["result"]["value"] == ["ok"]
    finally:
        await worker_queue.aclose()
        await producer.aclose()


async def test_keyed_enqueue_validation_errors(memory_url):
    app = Asynq(memory_url)
    queue = FlowQueue(app, [BATCH_JOB])

    async def async_merge(a: Batch, b: Batch) -> Batch:
        return a

    try:
        with pytest.raises(ValueError, match="concurrency_key"):
            await queue.enqueue(BATCH_JOB, Batch(["a"]), concurrency_key="   ")
        with pytest.raises(ValueError, match="coalesce requires concurrency_key"):
            await queue.enqueue(BATCH_JOB, Batch(["a"]), coalesce=merge_batches)
        with pytest.raises(TypeError, match="synchronous"):
            await queue.enqueue(BATCH_JOB, Batch(["a"]), concurrency_key="k", coalesce=cast(Any, async_merge))
    finally:
        await queue.aclose()


async def test_keyed_obsolete_redelivery_publishes_promoted_successor_immediately(memory_url, run_app):
    batch_runs.clear()
    app = Asynq(memory_url, retry_delay=lambda *_: 0)
    queue = FlowQueue(app, [BATCH_JOB])
    publishes = 0

    @app.before_enqueue
    def drop_first_promotion_publish(name: str, headers: dict[str, str]) -> None:
        nonlocal publishes
        publishes += 1
        # Publish 1 is r1; publish 2 is r2's promotion right after r1 commits succeeded.
        if publishes == 2:
            raise ConnectionError("lost promotion publish")

    try:
        r1 = await queue.enqueue(BATCH_JOB, Batch(["one"]), concurrency_key="retry-promote")
        r2 = await queue.enqueue(BATCH_JOB, Batch(["two"]), concurrency_key="retry-promote")
        # Long health_check_interval proves r2 is published by r1's redelivery, not _reconcile.
        async with run_app(app, health_check_interval=60.0):
            row1 = await wait_terminal(queue.runner.store, r1)
            row2 = await wait_terminal(queue.runner.store, r2)
            assert row1["status"] == "succeeded" and row1["result"]["value"] == ["one"]
            assert row2["status"] == "succeeded" and row2["result"]["value"] == ["two"]
        assert publishes == 3
    finally:
        await queue.aclose()
