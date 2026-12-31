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


def batch_lane_key(batch: Batch) -> str:
    return batch.hold


def summarize_batch(items: list[str]) -> str:
    return ",".join(items)


def summarize_ok(ok: Any) -> str:
    return ",".join(ok.value)


def format_failed(err: Any) -> str:
    return f"failed:{err.node_id}"


@Job.define("parent_keyed_call")
def PARENT_KEYED_CALL(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    result = f.call(BATCH_JOB, batch, concurrency_key=batch_lane_key, coalesce=merge_batches)
    return f.step(summarize_batch, result)


def _make_try_call_job() -> Job[Batch, str]:
    from spater.flow import Failed, Succeeded

    def ok_str(ok: Succeeded[list[str]]) -> str:
        return ",".join(ok.value)

    def err_str(err: Failed) -> str:
        return f"failed:{err.node_id}"

    @Job.define("parent_keyed_try_call")
    def job(f: Builder, batch: Ref[Batch]) -> Ref[str]:
        outcome = f.try_call(BATCH_JOB, batch, concurrency_key=batch_lane_key, coalesce=merge_batches)
        return f.branch(
            outcome,
            {
                Succeeded: lambda b, ok: b.step(ok_str, ok),
                Failed: lambda b, err: b.step(err_str, err),
            },
        )

    return job


PARENT_KEYED_TRY_CALL = _make_try_call_job()


async def test_keyed_call_parks_parent_and_wakes_on_child_completion(flow_url, run_app):
    batch_runs.clear()
    lane = "call-park-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    app = Asynq(flow_url)
    # Note: only register PARENT_KEYED_CALL; FlowQueue auto-collects nested BATCH_JOB!
    queue = FlowQueue(app, [PARENT_KEYED_CALL])
    try:
        # Hold the lane with an external enqueue first.
        ext_id = await queue.enqueue(BATCH_JOB, Batch(["ext"], hold=lane), concurrency_key=lane)
        parent_id = await queue.enqueue(PARENT_KEYED_CALL, Batch(["from-parent"], hold=lane))

        # Concurrency=1 proves parent genuinely parks and releases its worker slot so child can run!
        async with run_app(app, concurrency=1):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            # Parent has created a queued child and parked; let external child finish.
            release.set()
            ext_row = await wait_terminal(queue.runner.store, ext_id)
            parent_row = await wait_terminal(queue.runner.store, parent_id)
            assert ext_row["status"] == "succeeded"
            assert parent_row["status"] == "succeeded"
            assert parent_row["result"]["value"] == "from-parent"
    finally:
        batch_events.pop(lane, None)
        await queue.aclose()


async def test_keyed_call_coalesces_across_parents_and_external_enqueue(flow_url, run_app):
    batch_runs.clear()
    lane = "call-coalesce-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(app, [PARENT_KEYED_CALL])
    try:
        ext_head = await queue.enqueue(
            BATCH_JOB, Batch(["head"], hold=lane), concurrency_key=lane, coalesce=merge_batches
        )
        p1 = await queue.enqueue(PARENT_KEYED_CALL, Batch(["p1"], hold=lane))
        p2 = await queue.enqueue(PARENT_KEYED_CALL, Batch(["p2"], hold=lane))

        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            # Poll store cleanly until both parents are waiting on the single queued child.
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane, status="queued"
                )
                if len(queued_rows) == 1 and queued_rows[0].get("coalesced_count") == 1:
                    break
                await asyncio.sleep(0.02)
            else:
                pytest.fail("both parents did not coalesce onto one queued child")

            follower_id = queued_rows[0]["id"]
            # External enqueue also coalesces into the SAME queued child!
            ext_follow = await queue.enqueue(
                BATCH_JOB, Batch(["ext2"], hold=lane), concurrency_key=lane, coalesce=merge_batches
            )
            assert ext_follow == follower_id

            # Release head; one merged child runs and wakes both parents!
            batch_events.pop(lane, None)
            release.set()

            r_head = await wait_terminal(queue.runner.store, ext_head)
            r_follow = await wait_terminal(queue.runner.store, follower_id)
            r_p1 = await wait_terminal(queue.runner.store, p1)
            r_p2 = await wait_terminal(queue.runner.store, p2)

            assert r_head["status"] == "succeeded"
            assert r_follow["status"] == "succeeded"
            expected_items = r_follow["result"]["value"]
            assert sorted(expected_items) == ["ext2", "p1", "p2"]
            assert r_p1["status"] == "succeeded" and r_p1["result"]["value"] == ",".join(expected_items)
            assert r_p2["status"] == "succeeded" and r_p2["result"]["value"] == ",".join(expected_items)

        # Exactly 2 child executions total: head + one coalesced follower.
        observed_child_ids = [rid for rid, _ in batch_runs if rid in {ext_head, follower_id}]
        assert len(observed_child_ids) == 2
    finally:
        batch_events.pop(lane, None)
        await queue.aclose()


async def test_keyed_call_and_try_call_handle_child_failure_and_cancellation(flow_url, run_app):
    batch_runs.clear()
    app = Asynq(flow_url)
    queue = FlowQueue(app, [PARENT_KEYED_CALL, PARENT_KEYED_TRY_CALL])
    try:
        p_fail = await queue.enqueue(PARENT_KEYED_CALL, Batch(["bad"], hold="fail-lane", fail=True))
        p_try = await queue.enqueue(PARENT_KEYED_TRY_CALL, Batch(["bad"], hold="try-fail-lane", fail=True))

        async with run_app(app, concurrency=4):
            r_fail = await wait_terminal(queue.runner.store, p_fail)
            r_try = await wait_terminal(queue.runner.store, p_try)
            assert r_fail["status"] == "failed" and "boom" in r_fail["error"]
            assert r_try["status"] == "succeeded" and r_try["result"]["value"] == "failed:process_batch"
    finally:
        await queue.aclose()


async def test_cancelling_parked_parent_leaves_shared_child_intact_and_reconcile_wakes_orphaned_waiter(
    flow_url, run_app
):
    batch_runs.clear()
    lane = "cancel-parent-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(app, [PARENT_KEYED_CALL])
    try:
        ext_head = await queue.enqueue(
            BATCH_JOB, Batch(["head"], hold=lane), concurrency_key=lane, coalesce=merge_batches
        )
        p_keep = await queue.enqueue(PARENT_KEYED_CALL, Batch(["keep"], hold=lane))
        p_cancel = await queue.enqueue(PARENT_KEYED_CALL, Batch(["drop"], hold=lane))

        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane, status="queued"
                )
                if len(queued_rows) == 1 and queued_rows[0].get("coalesced_count") == 1:
                    break
                await asyncio.sleep(0.02)
            else:
                pytest.fail("parents did not park on shared child")

            follower_id = queued_rows[0]["id"]
            # Cancel one parked parent; shared follower and other parent must still succeed!
            await queue.cancel(p_cancel)
            assert (await queue.runner.inspect(p_cancel))["status"] == "cancelled"
            assert await queue.runner.store.waiters_for_target(follower_id) == [p_keep]

            batch_events.pop(lane, None)
            release.set()

            assert (await wait_terminal(queue.runner.store, ext_head))["status"] == "succeeded"
            r_keep = await wait_terminal(queue.runner.store, p_keep)
            assert r_keep["status"] == "succeeded"
            assert sorted(r_keep["result"]["value"].split(",")) == ["drop", "keep"]
    finally:
        batch_events.pop(lane, None)
        await queue.aclose()


async def test_reconcile_recovers_parked_waiter_after_lost_wake(flow_url, run_app):
    batch_runs.clear()
    lane = "lost-wake-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    producer_app = Asynq(flow_url)
    producer = FlowQueue(producer_app, [PARENT_KEYED_CALL])
    worker_app = Asynq(flow_url)
    worker_queue = FlowQueue(worker_app, [PARENT_KEYED_CALL])
    dropped_wake = False

    @worker_app.before_enqueue
    def drop_waiter_wake_once(name: str, headers: dict[str, str]) -> None:
        nonlocal dropped_wake
        # First publish from worker is the keyed child; second publish is waking the parked parent.
        if not dropped_wake:
            dropped_wake = True
            raise ConnectionError("worker crashed before waking parked parent")

    try:
        # Hold the lane with an external child so parent parks waiting on its queued follower.
        ext_id = await producer.enqueue(BATCH_JOB, Batch(["ext"], hold=lane), concurrency_key=lane)
        parent_id = await producer.enqueue(PARENT_KEYED_CALL, Batch(["recovered"], hold=lane))

        # Run worker 1 where before_enqueue drops the promotion/wake publish; reconcile on worker 2 must recover!
        async with run_app(worker_app, concurrency=4, health_check_interval=60.0):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            for _ in range(100):
                queued_rows, _ = await worker_queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane, status="queued"
                )
                if len(queued_rows) == 1:
                    break
                await asyncio.sleep(0.02)
            batch_events.pop(lane, None)
            release.set()
            assert (await wait_terminal(worker_queue.runner.store, ext_id))["status"] == "succeeded"

        # Clean recovery worker with fast reconcile picks up pending_publish and wakes parent without failing it.
        recovery_app = Asynq(flow_url)
        recovery_queue = FlowQueue(recovery_app, [PARENT_KEYED_CALL])
        try:
            async with run_app(recovery_app, concurrency=4, health_check_interval=0.05):
                row = await wait_terminal(recovery_queue.runner.store, parent_id)
                assert row["status"] == "succeeded" and row["result"]["value"] == "recovered"
        finally:
            await recovery_queue.aclose()
    finally:
        batch_events.pop(lane, None)
        await worker_queue.aclose()
        await producer.aclose()


async def test_keyed_call_direct_runner_in_process_parity(flow_url):
    from spater.flow import Runner, Succeeded

    batch_runs.clear()
    lane = "direct-runner-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    async with Runner(flow_url) as runner:
        t1 = asyncio.create_task(runner.run(PARENT_KEYED_CALL, Batch(["first"], hold=lane)))
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        # While t1's child holds the lane, t2 and t3 coalesce onto one queued child in-process.
        t2 = asyncio.create_task(runner.run(PARENT_KEYED_CALL, Batch(["second"], hold=lane)))
        t3 = asyncio.create_task(runner.run(PARENT_KEYED_CALL, Batch(["third"], hold=lane)))
        for _ in range(100):
            queued_rows, _ = await runner.store.run_page(offset=0, limit=10, concurrency_key=lane, status="queued")
            if len(queued_rows) == 1 and queued_rows[0].get("coalesced_count") == 1:
                break
            await asyncio.sleep(0.02)
        batch_events.pop(lane, None)
        release.set()

        r1, r2, r3 = await asyncio.gather(t1, t2, t3)
        assert isinstance(r1, Succeeded) and r1.value == "first"
        assert isinstance(r2, Succeeded) and sorted(r2.value.split(",")) == ["second", "third"]
        assert isinstance(r3, Succeeded) and r3.value == r2.value
    batch_events.pop(lane, None)


@Job.define("declared_batch", provides=[PerStep(run_info)], concurrency_key=batch_lane_key, coalesce=merge_batches)
def DECLARED_BATCH_JOB(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.step(summarize_batch, f.step(process_batch, batch))


@Job.define("parent_inherits_declared")
def PARENT_INHERITS_DECLARED(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch)


@Job.define("parent_barrier_override")
def PARENT_BARRIER_OVERRIDE(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch, coalesce=None)


@Job.define("parent_inline_opt_out")
def PARENT_INLINE_OPT_OUT(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch, concurrency_key=None)


@Job.define("parent_keep_latest")
def PARENT_KEEP_LATEST(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch, coalesce="keep_latest")


@Job.define("parent_keep_first")
def PARENT_KEEP_FIRST(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch, coalesce="keep_first")


@Job.define("self_deadlock_root", concurrency_key=batch_lane_key)
def SELF_DEADLOCK_ROOT(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch)


@Job.define("nested_inline_helper")
def NESTED_INLINE_HELPER(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(DECLARED_BATCH_JOB, batch)


@Job.define("nested_self_deadlock_root", concurrency_key=batch_lane_key)
def NESTED_SELF_DEADLOCK_ROOT(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(NESTED_INLINE_HELPER, batch)


async def test_declarative_job_concurrency_enqueue_inheritance_overrides_and_policies(flow_url, run_app):
    batch_runs.clear()
    lane = "declared-enqueue-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(app, [DECLARED_BATCH_JOB])
    try:
        # Inherits concurrency_key + merge_batches automatically without passing either.
        r1 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["a"], hold=lane))
        r2 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["b"], hold=lane))
        r3 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["c"], hold=lane))
        assert r2 == r3

        # coalesce=None creates a distinct FIFO barrier behind r2.
        r_barrier = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["barrier"], hold=lane), coalesce=None)
        assert r_barrier not in (r1, r2)

        # keep_latest / keep_first policies work directly on FlowQueue.enqueue too.
        r_latest_1 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["l1"], hold=lane), coalesce="keep_latest")
        r_latest_2 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["l2"], hold=lane), coalesce="keep_latest")
        assert r_latest_1 == r_latest_2
        assert r_latest_1 != r_barrier

        r_first_1 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["f1"], hold=lane), coalesce=None)
        r_first_2 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["f2"], hold=lane), coalesce="keep_first")
        # r_first_1 had coalesce=None so it is non-coalescable; r_first_2 starts a coalescable tail.
        assert r_first_2 != r_first_1
        r_first_3 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["f3"], hold=lane), coalesce="keep_first")
        assert r_first_3 == r_first_2

        # concurrency_key=None opts out of keying and runs immediately even while lane is blocked!
        r_unkeyed = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["free"], hold="unblocked"), concurrency_key=None)

        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            unkeyed_row = await wait_terminal(queue.runner.store, r_unkeyed)
            assert unkeyed_row["status"] == "succeeded" and unkeyed_row["result"]["value"] == "free"
            assert unkeyed_row.get("concurrency_key") is None

            batch_events.pop(lane, None)
            release.set()

            res1 = await wait_terminal(queue.runner.store, r1)
            res2 = await wait_terminal(queue.runner.store, r2)
            res_bar = await wait_terminal(queue.runner.store, r_barrier)
            res_lat = await wait_terminal(queue.runner.store, r_latest_1)
            res_f1 = await wait_terminal(queue.runner.store, r_first_1)
            res_f2 = await wait_terminal(queue.runner.store, r_first_2)

            assert res1["result"]["value"] == "a"
            assert res2["result"]["value"] == "b,c"
            assert res_bar["result"]["value"] == "barrier"
            assert res_lat["result"]["value"] == "l2"
            assert res_f1["result"]["value"] == "f1"
            assert res_f2["result"]["value"] == "f2"
            lane_only = [",".join(items) for _, items in batch_runs if items != ["free"]]
            assert lane_only == ["a", "b,c", "barrier", "l2", "f1", "f2"]
    finally:
        batch_events.pop(lane, None)
        await queue.aclose()


async def test_declarative_child_call_inheritance_policies_and_opt_out(flow_url, run_app):
    batch_runs.clear()
    lane = "declared-child-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    app = Asynq(flow_url)
    queue = FlowQueue(
        app,
        [
            PARENT_INHERITS_DECLARED,
            PARENT_BARRIER_OVERRIDE,
            PARENT_INLINE_OPT_OUT,
            PARENT_KEEP_LATEST,
            PARENT_KEEP_FIRST,
        ],
    )
    try:
        head = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["head"], hold=lane))
        p_inh_1 = await queue.enqueue(PARENT_INHERITS_DECLARED, Batch(["i1"], hold=lane))
        p_inh_2 = await queue.enqueue(PARENT_INHERITS_DECLARED, Batch(["i2"], hold=lane))
        p_inline = await queue.enqueue(PARENT_INLINE_OPT_OUT, Batch(["inline"], hold="unblocked"))

        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            # Inline opt-out finishes immediately even while `lane` is held.
            r_inline = await wait_terminal(queue.runner.store, p_inline)
            assert r_inline["status"] == "succeeded" and r_inline["result"]["value"] == "inline"

            # Wait until both inheriting parents park on the single coalesced child.
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane, status="queued"
                )
                if len(queued_rows) == 1 and queued_rows[0].get("coalesced_count") == 1:
                    break
                await asyncio.sleep(0.02)
            else:
                pytest.fail("inheriting parents did not coalesce onto one queued child")

            batch_events.pop(lane, None)
            release.set()

            assert (await wait_terminal(queue.runner.store, head))["result"]["value"] == "head"
            r1 = await wait_terminal(queue.runner.store, p_inh_1)
            r2 = await wait_terminal(queue.runner.store, p_inh_2)
            assert r1["status"] == "succeeded" and r2["status"] == "succeeded"
            assert sorted(r1["result"]["value"].split(",")) == ["i1", "i2"]
            assert r2["result"]["value"] == r1["result"]["value"]

        # Also exercise keep_latest and keep_first on keyed f.call under FlowQueue.
        lane_policy = "declared-child-policy-lane"
        entered2, release2 = asyncio.Event(), asyncio.Event()
        batch_events[lane_policy] = (entered2, release2)
        head2 = await queue.enqueue(DECLARED_BATCH_JOB, Batch(["h2"], hold=lane_policy))
        p_bar = await queue.enqueue(PARENT_BARRIER_OVERRIDE, Batch(["bar"], hold=lane_policy))
        async with run_app(app, concurrency=4):
            await asyncio.wait_for(entered2.wait(), timeout=5.0)
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane_policy, status="queued"
                )
                if len(queued_rows) == 1:
                    break
                await asyncio.sleep(0.02)
            # Enqueue two keep_latest callers sequentially behind the non-coalescable barrier.
            p_kl1 = await queue.enqueue(PARENT_KEEP_LATEST, Batch(["k1"], hold=lane_policy))
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane_policy, status="queued"
                )
                if len(queued_rows) == 2:
                    break
                await asyncio.sleep(0.02)
            p_kl2 = await queue.enqueue(PARENT_KEEP_LATEST, Batch(["k2"], hold=lane_policy))
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane_policy, status="queued"
                )
                if len(queued_rows) == 2 and queued_rows[1].get("coalesced_count") == 1:
                    break
                await asyncio.sleep(0.02)
            p_kf = await queue.enqueue(PARENT_KEEP_FIRST, Batch(["k3"], hold=lane_policy))
            for _ in range(100):
                queued_rows, _ = await queue.runner.store.run_page(
                    offset=0, limit=10, concurrency_key=lane_policy, status="queued"
                )
                if len(queued_rows) == 2 and queued_rows[1].get("coalesced_count") == 2:
                    break
                await asyncio.sleep(0.02)

            batch_events.pop(lane_policy, None)
            release2.set()

            assert (await wait_terminal(queue.runner.store, head2))["result"]["value"] == "h2"
            assert (await wait_terminal(queue.runner.store, p_bar))["result"]["value"] == "bar"
            r_kl1 = await wait_terminal(queue.runner.store, p_kl1)
            r_kl2 = await wait_terminal(queue.runner.store, p_kl2)
            r_kf = await wait_terminal(queue.runner.store, p_kf)
            # k1 -> replaced by k2 (keep_latest) -> kept as k2 by k3 (keep_first).
            assert r_kl1["result"]["value"] == "k2"
            assert r_kl2["result"]["value"] == "k2"
            assert r_kf["result"]["value"] == "k2"
    finally:
        batch_events.pop(lane, None)
        batch_events.pop("declared-child-policy-lane", None)
        await queue.aclose()


async def test_keyed_call_same_concurrency_key_fails_immediately_with_deadlock_error(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [SELF_DEADLOCK_ROOT, NESTED_SELF_DEADLOCK_ROOT])
    try:
        direct_id = await queue.enqueue(SELF_DEADLOCK_ROOT, Batch(["x"], hold="self-deadlock-direct"))
        nested_id = await queue.enqueue(NESTED_SELF_DEADLOCK_ROOT, Batch(["y"], hold="self-deadlock-nested"))

        async with run_app(app, concurrency=4):
            r_direct = await wait_terminal(queue.runner.store, direct_id)
            r_nested = await wait_terminal(queue.runner.store, nested_id)
            assert r_direct["status"] == "failed"
            assert "deadlock" in (r_direct.get("error") or "").lower()
            assert r_nested["status"] == "failed"
            assert "deadlock" in (r_nested.get("error") or "").lower()
    finally:
        await queue.aclose()


def _void_step(batch: Batch) -> None:
    _ = batch


@Job.define("void_keyed_child", concurrency_key=batch_lane_key)
def VOID_KEYED_CHILD(f: Builder, batch: Ref[Batch]) -> None:
    f.step(_void_step, batch)


@Job.define("parent_calls_void_keyed")
def PARENT_CALLS_VOID_KEYED(f: Builder, batch: Ref[Batch]) -> Ref[None]:
    return f.call(VOID_KEYED_CHILD, batch)


def _lane_a_key(batch: Batch) -> str:
    return f"{batch.hold}:A"


def _lane_b_key(batch: Batch) -> str:
    return f"{batch.hold}:B"


@Job.define("cycle_leaf_a", provides=[PerStep(run_info)], concurrency_key=_lane_a_key)
def CYCLE_LEAF_A(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.step(summarize_batch, f.step(process_batch, batch))


@Job.define("cycle_mid_b", concurrency_key=_lane_b_key)
def CYCLE_MID_B(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(CYCLE_LEAF_A, batch)


@Job.define("cycle_root_a", concurrency_key=_lane_a_key)
def CYCLE_ROOT_A(f: Builder, batch: Ref[Batch]) -> Ref[str]:
    return f.call(CYCLE_MID_B, batch)


async def test_indirect_cross_key_deadlock_fails_immediately(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [CYCLE_ROOT_A])
    try:
        root_id = await queue.enqueue(CYCLE_ROOT_A, Batch(["x"], hold="indirect-cycle"))
        async with run_app(app, concurrency=4):
            row = await wait_terminal(queue.runner.store, root_id)
            assert row["status"] == "failed"
            assert "deadlock" in (row.get("error") or "").lower()
    finally:
        await queue.aclose()


async def test_keyed_call_to_none_output_job_succeeds_without_key_error(flow_url, run_app):
    app = Asynq(flow_url)
    queue = FlowQueue(app, [PARENT_CALLS_VOID_KEYED])
    try:
        run_id = await queue.enqueue(PARENT_CALLS_VOID_KEYED, Batch(["v"], hold="void-lane"))
        async with run_app(app, concurrency=4):
            row = await wait_terminal(queue.runner.store, run_id)
            assert row["status"] == "succeeded"
    finally:
        await queue.aclose()


async def test_direct_runner_cancelling_active_keyed_child_drives_queued_successor(flow_url):
    from spater.flow import Runner, Succeeded

    batch_runs.clear()
    lane = "direct-cancel-successor-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    async with Runner(flow_url) as runner:
        t1 = asyncio.create_task(runner.run(PARENT_INHERITS_DECLARED, Batch(["first"], hold=lane)))
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        t2 = asyncio.create_task(runner.run(PARENT_INHERITS_DECLARED, Batch(["second"], hold=lane)))
        for _ in range(100):
            queued_rows, _ = await runner.store.run_page(offset=0, limit=10, concurrency_key=lane, status="queued")
            if len(queued_rows) == 1:
                break
            await asyncio.sleep(0.02)
        else:
            pytest.fail("second child did not queue behind active child")

        active_child = await runner.store.active_for_key(lane)
        assert active_child is not None
        batch_events.pop(lane, None)
        # Cancel the active keyed child; drive_lane MUST loop and drive the promoted successor!
        await runner.cancel(active_child["id"])
        release.set()

        r1, r2 = await asyncio.wait_for(asyncio.gather(t1, t2), timeout=10.0)
        from spater.flow import Failed

        assert isinstance(r1, Failed)  # cancelled child fails un-settled f.call
        assert isinstance(r2, Succeeded) and r2.value == "second"
    batch_events.pop(lane, None)


async def test_inspect_reconcile_false_and_delivery_options_preserved_across_wakeup(flow_url, run_app):
    batch_runs.clear()
    lane = "inspect-opts-lane"
    entered, release = asyncio.Event(), asyncio.Event()
    batch_events[lane] = (entered, release)
    producer_app = Asynq(flow_url)
    producer = FlowQueue(producer_app, [PARENT_INHERITS_DECLARED], delivery_timeout=321, delivery_max_retry=7)
    worker_app = Asynq(flow_url)
    worker_queue = FlowQueue(worker_app, [PARENT_INHERITS_DECLARED], delivery_timeout=999, delivery_max_retry=1)
    try:
        head = await producer.enqueue(DECLARED_BATCH_JOB, Batch(["h"], hold=lane))
        parent = await producer.enqueue(PARENT_INHERITS_DECLARED, Batch(["p"], hold=lane))

        async with run_app(worker_app, concurrency=4):
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            for _ in range(100):
                p_snap = await producer.runner.inspect(parent, reconcile=False)
                if p_snap.get("delivery", {}).get("waiting_on"):
                    break
                await asyncio.sleep(0.02)
            else:
                pytest.fail("parent did not park on keyed child")

            # Read-only inspect(reconcile=False) and inspect() must never strip waiting_on.
            snap_fast = await producer.runner.inspect(parent, reconcile=False)
            assert snap_fast["delivery"]["waiting_on"]
            snap_default = await producer.runner.inspect(parent)
            assert snap_default["delivery"]["waiting_on"]

            batch_events.pop(lane, None)
            release.set()

            assert (await wait_terminal(producer.runner.store, head))["status"] == "succeeded"
            p_done = await wait_terminal(producer.runner.store, parent)
            assert p_done["status"] == "succeeded" and p_done["result"]["value"] == "p"
            assert p_done.get("delivery_options") == {"timeout": 321, "max_retry": 7}
    finally:
        batch_events.pop(lane, None)
        await worker_queue.aclose()
        await producer.aclose()


async def test_flow_queue_init_is_lazy_for_unreachable_postgres() -> None:
    app = Asynq("postgresql://postgres@127.0.0.1:1/nonexistent")
    queue = FlowQueue(app, [DECLARED_BATCH_JOB])
    assert app._inspector is None
    assert queue.runner._inspector is None
    await queue.aclose()
