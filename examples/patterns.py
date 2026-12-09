"""Production task-queue patterns on the in-process ``memory://`` broker.

Showcases:
  1. @app.lifespan          — worker resource setup & teardown
  2. @app.middleware        — timing & logging around every task
  3. @app.on_error          — hook called on every failed attempt
  4. @app.group_aggregator  — batching grouped tasks into one aggregated task
  5. Semaphore + RateLimited — cross-worker concurrency caps without failure stats
  6. Cooperative cancellation — polling TaskContext in a long-running handler

Run with zero external services:

    uv run --no-sync python examples/patterns.py
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

import spater
from spater import Asynq, TaskContext
from spater.rate import Semaphore
from spater.testing import advance_time, drain, memory_url, reset_memory


@dataclass
class DigestItem:
    user: str
    event: str


@contextlib.asynccontextmanager
async def running_worker(app: Asynq, **options: Any) -> AsyncGenerator[None, None]:
    """Runs `app.arun_worker(...)` in the background so `@app.lifespan` executes."""
    opts = {
        "task_check_interval": 0.02,
        "delayed_task_check_interval": 0.05,
        "heartbeat_interval": 0.2,
        "install_signal_handlers": False,
        "shutdown_timeout": 2,
        **options,
    }
    task = asyncio.create_task(app.arun_worker(**opts))
    # Give the worker a moment to enter lifespan and start polling.
    for _ in range(100):
        if app.inspector.servers() or task.done():
            break
        await asyncio.sleep(0.02)
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def wait_until(predicate: Any, *, timeout: float = 5.0) -> Any:
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        await asyncio.sleep(0.02)


async def main() -> None:
    url = memory_url("patterns")
    app = Asynq(url)

    # Shared state populated by @app.lifespan, @app.on_error, and tasks.
    resources: dict[str, str] = {}
    recorded_errors: list[tuple[str, str]] = []
    sent_digests: list[tuple[str, list[str]]] = []

    # 1. Lifespan: open shared clients/pools on worker startup, close on shutdown.
    @app.lifespan
    async def lifespan(_app: Asynq) -> AsyncGenerator[None, None]:
        resources["http_pool"] = "open"
        print("  [lifespan] startup  -> initialized http_pool")
        try:
            yield
        finally:
            resources["http_pool"] = "closed"
            print("  [lifespan] shutdown -> closed http_pool")

    # 2. Middleware: wraps every task handler (first registered is outermost).
    @app.middleware
    async def timing_middleware(ctx: TaskContext, call_next: Any) -> Any:
        t0 = time.perf_counter()
        try:
            result = await call_next(ctx)
        except BaseException as exc:
            ms = (time.perf_counter() - t0) * 1000
            print(f"  [middleware] {ctx.type} raised {type(exc).__name__} after {ms:.1f}ms")
            raise
        ms = (time.perf_counter() - t0) * 1000
        print(f"  [middleware] {ctx.type} ok in {ms:.1f}ms")
        return result

    # 3. Error hook: invoked on every failed attempt (useful for Sentry/metrics).
    @app.on_error
    def on_error(ctx: TaskContext, exc: BaseException) -> None:
        recorded_errors.append((ctx.type, f"{type(exc).__name__}: {exc}"))
        print(f"  [on_error]   {ctx.type} (retry {ctx.retry_count}/{ctx.max_retry}): {type(exc).__name__}: {exc}")

    @app.task("report:build", retention=60)
    async def build_report(name: str) -> str:
        assert resources.get("http_pool") == "open"
        return f"report:{name} (pool={resources['http_pool']})"

    @app.task("billing:charge", max_retry=0)
    async def charge_card(invoice_id: str) -> None:
        raise ValueError(f"declined invoice {invoice_id}")

    # 4. Group aggregation: combine many grouped tasks into a single batch task.
    @app.task("digest:item")
    async def digest_item(_item: DigestItem) -> None:
        raise AssertionError("grouped items are only processed in aggregate")

    @app.task("digest:send", retention=60)
    async def send_digest(events: list[str], ctx: TaskContext) -> int:
        sent_digests.append((ctx.queue, events))
        print(f"  [digest:send] delivered batch of {len(events)} events: {events}")
        return len(events)

    @app.group_aggregator
    def aggregate_digest(group: str, tasks: list[spater.Task]) -> spater.Task:
        events = [f"{json.loads(t.payload)['user']}:{json.loads(t.payload)['event']}" for t in tasks]
        print(f"  [aggregator]  combining {len(tasks)} tasks from group {group!r}")
        return send_digest.task(sorted(events))

    # 5. Distributed semaphore rate limiting (`RateLimited` retries without counting as a failure).
    sema = Semaphore(url, "upstream-api", max_tokens=1)
    slot_held = asyncio.Event()
    release_slot = asyncio.Event()

    @app.task("api:call", queue="api", retention=60)
    async def call_api(request_id: str, ctx: TaskContext) -> str:
        async with sema.hold(ctx, retry_after=10):
            if request_id == "req-1":
                slot_held.set()
                await release_slot.wait()
            return f"ok:{request_id}"

    # 6. Cooperative cancellation: sync handlers poll `ctx.cancelled` / `ctx.raise_if_cancelled()`.
    export_started = asyncio.Event()
    loop = asyncio.get_running_loop()

    @app.task("export:rows", max_retry=0)
    def export_rows(total_rows: int, ctx: TaskContext) -> int:
        loop.call_soon_threadsafe(export_started.set)
        processed = 0
        for _ in range(total_rows):
            ctx.raise_if_cancelled()
            time.sleep(0.01)
            processed += 1
        return processed

    try:
        # -- Section 1-3: Lifespan, middleware, and on_error ------------------
        print("1) Lifespan, middleware, and @app.on_error")
        report_info = await build_report.aenqueue("q4")
        charge_info = await charge_card.aenqueue("inv-99")
        async with running_worker(app):
            report = await build_report.wait_result(report_info, timeout=5)
            await wait_until(lambda: app.inspector.get_task_info("default", charge_info.id).state == "archived")
        print(f"   Report result:   {report}")
        print(f"   Recorded errors: {recorded_errors}")
        print(f"   Pool after stop: {resources['http_pool']}\n")

        # -- Section 4: Group aggregation with advance_time + drain -----------
        print("2) Group aggregation (advance_time + drain)")
        for user, event in [("ada", "login"), ("grace", "upload"), ("linus", "comment")]:
            info = await digest_item.aenqueue(DigestItem(user=user, event=event), group="daily-digest")
            assert info.state == "aggregating"
        print(f"   Queued groups before grace period: {app.inspector.groups('default')}")
        # Jump past the 60s group grace period so the aggregator fires immediately.
        advance_time(app, 61)
        await drain(app, group_grace_period=60, delayed_task_check_interval=0.02)
        while not sent_digests:
            await drain(app, group_grace_period=60, delayed_task_check_interval=0.02)
        print(f"   Aggregated batches: {sent_digests}\n")

        # -- Section 5: Semaphore + RateLimited -------------------------------
        print("3) Semaphore rate limiting (RateLimited retries without failure)")
        first = await call_api.aenqueue("req-1")
        async with running_worker(app, queues={"api": 1}, concurrency=2):
            await asyncio.wait_for(slot_held.wait(), timeout=5)
            second = await call_api.aenqueue("req-2")
            rl_info = await wait_until(
                lambda: (i := app.inspector.get_task_info("api", second.id)).state == "retry" and i
            )
            q_info = app.inspector.get_queue_info("api")
            print(
                f"   req-2 while req-1 holds token: state={rl_info.state!r}, "
                f"retried={rl_info.retried}, queue_failed={q_info.failed}"
            )
            release_slot.set()
            res1 = await call_api.wait_result(first, timeout=5)
            advance_time(app, 10)
            res2 = await call_api.wait_result(second, timeout=5)
        print(f"   Completed after token release: req-1={res1!r}, req-2={res2!r}\n")

        # -- Section 6: Cooperative cancellation ------------------------------
        print("4) Cooperative cancellation (TaskContext + Inspector.cancel_processing)")
        export_info = await export_rows.aenqueue(10_000)
        async with running_worker(app):
            await asyncio.wait_for(export_started.wait(), timeout=5)
            await asyncio.sleep(0.1)  # allow cancel subscription to register
            app.inspector.cancel_processing(export_info.id)
            canceled = await wait_until(
                lambda: (i := app.inspector.get_task_info("default", export_info.id)).state == "archived" and i
            )
        print(f"   Canceled task state={canceled.state!r}, last_err={canceled.last_err!r}")
    finally:
        reset_memory(url)


if __name__ == "__main__":
    asyncio.run(main())
