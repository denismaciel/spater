"""Broker delivery for durable runs. Each delivery drives one run until it parks or finishes."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, TypeVar, overload
from uuid import NAMESPACE_URL, uuid4, uuid5

from spater._core import TaskInfo
from spater.app import Asynq
from spater.context import TaskContext
from spater.errors import (
    FailedPreconditionError,
    HandlerNotFound,
    QueueNotFoundError,
    TaskIDConflictError,
    TaskNotFoundError,
)
from spater.inspector import Inspector
from spater.options import CoalescePolicy
from spater.worker import is_async_callable

from ._executor import StepErrorHandler, StepExecutor, StepMiddleware
from ._nodes import (
    _UNSET,
    DuplicatePolicy,
    Job,
    RunExistsError,
    _BranchNode,
    _CallNode,
    _MapNode,
    _Scope,
    _UnsetType,
)
from ._run_store import ClaimLost, DeliveryWatch, Record, RunStore, now
from ._run_values import decode
from ._runner import Parked, Runner, _build_coalesce
from ._types import normalize


def _collect_jobs(jobs: Sequence[Job[Any, Any]]) -> dict[tuple[str, str], Job[Any, Any]]:
    collected: dict[tuple[str, str], Job[Any, Any]] = {}

    def visit_scope(scope: _Scope) -> None:
        for node in scope.nodes:
            if isinstance(node, (_CallNode, _MapNode)):
                visit_job(node.job)
            elif isinstance(node, _BranchNode):
                for arm in node.arms.values():
                    visit_scope(arm)

    def visit_job(job: Job[Any, Any]) -> None:
        key = (job.name, job.digest)
        if key in collected:
            return
        collected[key] = job
        visit_scope(job._root)

    for job in jobs:
        visit_job(job)
    return collected


InT = TypeVar("InT")


@dataclass(frozen=True)
class _Delivery:
    job: str
    version: str
    run_id: str
    input: Any = None
    rerun_of: str | None = None
    submitted_at: float | None = None
    concurrency_key: str | None = None
    admitted: bool = False


log = logging.getLogger("spater.flow")


async def _reconcile_delivery(
    store: RunStore,
    inspector: Inspector,
    watch: DeliveryWatch,
    *,
    publish: Callable[[Record], Awaitable[None]] | None = None,
) -> bool:
    async def lookup(task_id: str) -> TaskInfo | None:
        try:
            return await inspector.aget_task_info(watch.queue or "default", task_id)
        except (QueueNotFoundError, TaskNotFoundError):
            return None

    if watch.waiting_on:
        for target_id in watch.waiting_on:
            try:
                target = await store.get(target_id)
            except KeyError:
                continue
            if target["status"] in ("succeeded", "failed", "cancelled"):
                if publish is None:
                    return False
                woken = await store.wake_waiter(watch.root_id, target_id)
                if woken is not None:
                    await publish(woken)
                return False
        if watch.due is None:
            return False
    info = await lookup(watch.expected)
    if info is None and watch.pending_publish:
        if publish is None:
            return False
        current = await store.delivery_watch(watch.root_id)
        if current == watch:
            row = await store.get(watch.root_id)
            if row["status"] == "running" and row.get("delivery", {}).get("pending_publish"):
                await publish(row)
        return False
    if info is None and watch.previous is not None:
        publisher = await lookup(watch.previous)
        if publisher is not None and publisher.state not in ("archived", "completed"):
            return False
        info = await lookup(watch.expected)
        if info is None and publisher is not None and publisher.state == "archived":
            info = publisher
    if info is None and watch.queue is not None:
        reason = f"broker delivery {watch.expected} is missing from queue {watch.queue!r}"
    elif info is not None and info.type == "spater.flow.deliver" and info.state == "archived":
        reason = f"broker archived delivery {info.id} after {info.retried} retries: {info.last_err}"
    else:
        return False
    await store.fail_delivery(watch, reason)
    if publish is not None and watch.concurrency_key is not None:
        active = await store.active_for_key(watch.concurrency_key)
        if active is not None and active.get("delivery", {}).get("pending_publish"):
            await publish(active)
    if publish is not None:
        for waiter_id in await store.waiters_for_target(watch.root_id):
            woken = await store.wake_waiter(waiter_id, watch.root_id)
            if woken is not None:
                await publish(woken)
    return True


class FlowQueue:
    """Register a run dispatcher on an Asynq app.

    Producers and workers register the same job versions. An initial delivery
    carries the input, so a worker can create the run even if the producer exits
    immediately after enqueue. Inspect it through `runner` after its first claim.
    Each delivery has 24 hours and three transport retries by default. Set
    `delivery_timeout` and `delivery_max_retry` on the producer to override
    them for the initial message and all wakes. Time parked between deliveries
    does not count toward their timeout. Stop the worker before calling
    `aclose()` to release its providers.
    """

    def __init__(
        self,
        app: Asynq,
        jobs: Sequence[Job[Any, Any]],
        *,
        concurrency: int = 10,
        delivery_timeout: int | timedelta = timedelta(days=1),
        delivery_max_retry: int = 3,
        executor: StepExecutor | None = None,
        middleware: Sequence[StepMiddleware] = (),
        on_error: Sequence[StepErrorHandler] = (),
        pool_size: int = 4,
    ) -> None:
        timeout = delivery_timeout.total_seconds() if isinstance(delivery_timeout, timedelta) else delivery_timeout
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not 1 <= timeout <= 2**31 - 1
            or timeout % 1
        ):
            raise ValueError("delivery_timeout must be a positive whole number of seconds up to 2147483647")
        if type(delivery_max_retry) is not int or not 0 <= delivery_max_retry <= 2**31 - 1:
            raise ValueError("delivery_max_retry must be an integer between 0 and 2147483647")
        self._app = app
        self._cursor = ""
        self._maintenance = asyncio.Lock()
        self._url = app.redis_url
        self._delivery_timeout = int(timeout)
        self._delivery_max_retry = delivery_max_retry
        self._jobs = _collect_jobs(jobs)
        self.runner = Runner(
            self._url,
            concurrency=concurrency,
            executor=executor,
            middleware=middleware,
            on_error=on_error,
            pool_size=pool_size,
            inspector=lambda: app.inspector,
        )
        self._task = app.task("spater.flow.deliver", timeout=timeout, max_retry=delivery_max_retry)(self._deliver)
        app._worker_maintenance.append(self._reconcile)

    def middleware(self, fn: StepMiddleware) -> StepMiddleware:
        """Register step middleware on the underlying runner."""
        return self.runner.middleware(fn)

    def on_error(self, fn: StepErrorHandler) -> StepErrorHandler:
        """Register a step failure hook on the underlying runner."""
        return self.runner.on_error(fn)

    async def _reconcile(self) -> None:
        if self._maintenance.locked():
            return
        async with self._maintenance:
            self._cursor, watches = await self.runner.store.delivery_watches(self._cursor)
            for watch in watches:
                try:
                    await _reconcile_delivery(self.runner.store, self._app.inspector, watch, publish=self._publish_run)
                except Exception:
                    log.exception("flow delivery reconciliation failed for root %s", watch.root_id)

    async def _publish_run(self, row: Record) -> None:
        delivery = _Delivery(
            row["job"],
            row["definition"],
            row["id"],
            rerun_of=row.get("rerun_of"),
            submitted_at=row.get("started_at"),
            concurrency_key=row.get("concurrency_key"),
            admitted=True,
        )
        delivery_state = row.get("delivery", {})
        delivery_opts = row.get("delivery_options", {})
        task_id = str(delivery_state.get("expected") or row["id"])
        timeout = delivery_state.get("timeout", delivery_opts.get("timeout", self._delivery_timeout))
        max_retry = delivery_state.get("max_retry", delivery_opts.get("max_retry", self._delivery_max_retry))
        try:
            await self._task.aenqueue(
                delivery,
                task_id=task_id,
                queue=row.get("broker_queue") or "default",
                timeout=timeout,
                max_retry=max_retry,
            )
        except TaskIDConflictError:
            pass

    async def _publish_pending(self, concurrency_key: str) -> None:
        active = await self.runner.store.active_for_key(concurrency_key)
        if active is not None and active.get("delivery", {}).get("pending_publish"):
            await self._publish_run(active)

    async def _wake_waiters(self, target_run_id: str) -> None:
        for waiter_id in await self.runner.store.waiters_for_target(target_run_id):
            woken = await self.runner.store.wake_waiter(waiter_id, target_run_id)
            if woken is not None:
                await self._publish_run(woken)

    @overload
    async def enqueue(
        self,
        job: Job[None, Any],
        input: None = None,
        *,
        run_id: str | None = None,
        on_duplicate: DuplicatePolicy = "fail",
        queue: str = "default",
        concurrency_key: str | None | _UnsetType = _UNSET,
        coalesce: CoalescePolicy | Callable[[None, None], None] | None | _UnsetType = _UNSET,
    ) -> str: ...

    @overload
    async def enqueue(
        self,
        job: Job[InT, Any],
        input: InT,
        *,
        run_id: str | None = None,
        on_duplicate: DuplicatePolicy = "fail",
        queue: str = "default",
        concurrency_key: str | None | _UnsetType = _UNSET,
        coalesce: CoalescePolicy | Callable[[InT, InT], InT] | None | _UnsetType = _UNSET,
    ) -> str: ...

    async def enqueue(
        self,
        job: Job[Any, Any],
        input: Any = None,
        *,
        run_id: str | None = None,
        on_duplicate: DuplicatePolicy = "fail",
        queue: str = "default",
        concurrency_key: str | None | _UnsetType = _UNSET,
        coalesce: CoalescePolicy | Callable[[Any, Any], Any] | None | _UnsetType = _UNSET,
    ) -> str:
        """Queue a new run and return its stable run ID.

        When `concurrency_key` is omitted, any default `concurrency_key` and
        `coalesce` declared on `@Job.define(...)` are applied automatically.
        Pass `coalesce=None` to enqueue a FIFO barrier without coalescing, or
        `concurrency_key=None` to opt out of keying for this call.
        """
        return await self._enqueue(
            job,
            input=input,
            queue=queue,
            run_id=run_id,
            on_duplicate=on_duplicate,
            concurrency_key=concurrency_key,
            coalesce=coalesce,
        )

    async def _enqueue(
        self,
        job: Job[Any, Any],
        *,
        input: Any,
        queue: str,
        run_id: str | None = None,
        on_duplicate: DuplicatePolicy = "fail",
        rerun_of: str | None = None,
        concurrency_key: str | None | _UnsetType = _UNSET,
        coalesce: CoalescePolicy | Callable[[Any, Any], Any] | None | _UnsetType = _UNSET,
    ) -> str:
        if on_duplicate not in ("fail", "use_existing"):
            raise ValueError("on_duplicate must be 'fail' or 'use_existing'")
        if not isinstance(queue, str) or not queue.strip():
            raise ValueError("queue must be a non-empty string")
        if run_id is not None and (not isinstance(run_id, str) or not run_id.strip()):
            raise ValueError("run_id must be a non-empty string")
        version = job.digest
        if (job.name, version) not in self._jobs:
            raise ValueError(f"job {job.name!r} version {version!r} is not registered")
        encoded = self.runner.validate(job, input)
        resolved_key: str | None
        if isinstance(concurrency_key, _UnsetType):
            default_key = job.concurrency_key
            if default_key is None or isinstance(default_key, str):
                resolved_key = default_key
            else:
                resolved_key = default_key() if job.input is None else default_key(input)
        else:
            resolved_key = concurrency_key
        if resolved_key is not None and (not isinstance(resolved_key, str) or not resolved_key.strip()):
            raise ValueError("concurrency_key must be a non-empty string")
        resolved_coalesce: CoalescePolicy | Callable[[Any, Any], Any] | None = (
            (job.coalesce if resolved_key is not None else None) if isinstance(coalesce, _UnsetType) else coalesce
        )
        if resolved_coalesce is not None:
            if resolved_key is None:
                raise ValueError("coalesce requires concurrency_key")
            if isinstance(resolved_coalesce, str):
                if resolved_coalesce not in ("keep_latest", "keep_first"):
                    raise ValueError("coalesce must be 'keep_latest', 'keep_first', or a synchronous callable")
            elif (
                not callable(resolved_coalesce)
                or isinstance(resolved_coalesce, type)
                or is_async_callable(resolved_coalesce)
            ):
                raise TypeError("coalesce must be 'keep_latest', 'keep_first', or a synchronous callable")
        identity = str(uuid4()) if run_id is None else run_id
        if resolved_key is not None:
            merge_encoded = _build_coalesce(
                resolved_coalesce,
                job,
                input,
                encoded,
                self.runner.validate,
            )

            run = self.runner._build_run(
                job,
                identity,
                encoded,
                identity,
                rerun_of=rerun_of,
                broker_queue=queue,
                concurrency_key=resolved_key,
                delivery_options={
                    "timeout": self._delivery_timeout,
                    "max_retry": self._delivery_max_retry,
                },
            )
            record, needs_publish = await self.runner.store.enqueue_keyed(
                run,
                job.to_json(),
                graph=job._graph_dict(),
                on_duplicate=on_duplicate,
                coalesce=merge_encoded,
            )
            if needs_publish:
                await self._publish_run(record)
            return str(record["id"])
        if run_id is not None:
            try:
                prior = await self.runner.store.get(identity)
            except KeyError:
                pass
            else:
                if on_duplicate == "fail":
                    raise RunExistsError(f"run {identity!r} already exists")
                if prior["job"] != job.name:
                    raise ValueError(f"run {identity!r} belongs to job {prior['job']!r}, not {job.name!r}")
                return identity
        delivery = _Delivery(job.name, version, identity, encoded, rerun_of, now(self._url))
        try:
            await self._task.aenqueue(delivery, task_id=identity, queue=queue)
        except TaskIDConflictError as exc:
            if on_duplicate == "use_existing":
                return identity
            raise RunExistsError(f"run {identity!r} is already queued") from exc
        return identity

    async def cancel(self, run_id: str, *, queue: str = "default") -> None:
        """Cancel a queued or running root run and drop its pending broker task if present."""
        tokens: tuple[str, ...] = (run_id,)
        broker_queue = queue
        concurrency_key: str | None = None
        admitted = False
        try:
            cancelled, prior_tokens = await self.runner.store.cancel_with_tokens(run_id)
        except KeyError:
            pass
        else:
            admitted = True
            broker_queue = cancelled.get("broker_queue") or queue
            concurrency_key = cancelled.get("concurrency_key")
            tokens = prior_tokens or ((run_id,) if "delivery" in cancelled else ())
        for token in tokens:
            try:
                await asyncio.to_thread(self._app.inspector.cancel_processing, token)
            except (TaskNotFoundError, QueueNotFoundError):
                pass
            try:
                await asyncio.to_thread(self._app.inspector.delete_task, broker_queue, token)
            except (TaskNotFoundError, QueueNotFoundError, FailedPreconditionError):
                pass
        if not admitted:
            # Handle race where worker admitted an unkeyed run between cancel_with_tokens and delete_task.
            try:
                cancelled, prior_tokens = await self.runner.store.cancel_with_tokens(run_id)
            except KeyError:
                pass
            else:
                broker_queue = cancelled.get("broker_queue") or queue
                concurrency_key = cancelled.get("concurrency_key")
                for token in prior_tokens:
                    with contextlib.suppress(TaskNotFoundError, QueueNotFoundError):
                        await asyncio.to_thread(self._app.inspector.cancel_processing, token)
                    with contextlib.suppress(TaskNotFoundError, QueueNotFoundError, FailedPreconditionError):
                        await asyncio.to_thread(self._app.inspector.delete_task, broker_queue, token)
        if concurrency_key is not None:
            await self._publish_pending(concurrency_key)
        await self._wake_waiters(run_id)

    async def _deliver(self, delivery: _Delivery, ctx: TaskContext) -> None:
        job = self._jobs.get((delivery.job, delivery.version))
        if job is None or job.digest != delivery.version:
            raise HandlerNotFound(f"job {delivery.job!r} version {delivery.version!r} is not registered")
        delivery_timeout = (
            int(ctx.message.timeout) if ctx.message.timeout and ctx.message.timeout > 0 else self._delivery_timeout
        )
        delivery_options = {
            "timeout": delivery_timeout,
            "max_retry": ctx.max_retry,
        }
        if ctx.id == delivery.run_id and not delivery.admitted:
            value = decode(delivery.input, normalize(job.input))
            encoded = self.runner.validate(job, value)
            await self.runner._create(
                job,
                delivery.run_id,
                encoded,
                delivery.run_id,
                broker_queue=ctx.queue,
                delivery_options=delivery_options,
                rerun_of=delivery.rerun_of,
            )
        next_id = str(uuid5(NAMESPACE_URL, f"spater.flow/continue/{ctx.id}"))
        try:
            result = await self.runner.deliver(
                job,
                delivery.run_id,
                delivery_id=ctx.id,
                next_delivery_id=next_id,
                on_publish=self._publish_run,
                broker_queue=ctx.queue,
                delivery_options=delivery_options,
            )
        except ClaimLost:
            return
        except asyncio.CancelledError:
            # If the run itself reached a terminal cancelled state, promote successor & wake waiters immediately.
            try:
                row = await self.runner.store.get(delivery.run_id)
            except KeyError:
                row = None
            if row is not None and row["status"] in ("succeeded", "failed", "cancelled"):
                if delivery.concurrency_key is not None:
                    await self._publish_pending(delivery.concurrency_key)
                await self._wake_waiters(delivery.run_id)
            raise
        if isinstance(result, Parked):
            if result.due is None and result.waiting_on:
                return
            continuation = _Delivery(
                job.name,
                delivery.version,
                delivery.run_id,
                concurrency_key=delivery.concurrency_key,
                admitted=True,
            )
            if result.due is None:
                try:
                    await self._task.aenqueue(
                        continuation,
                        task_id=next_id,
                        queue=ctx.queue,
                        max_retry=ctx.max_retry,
                        timeout=ctx.message.timeout,
                    )
                except TaskIDConflictError:
                    pass
                return
            delay = max(0.0, result.due - now(self._url))
            last_second = datetime.max.replace(microsecond=0, tzinfo=timezone.utc).timestamp()
            wake = min(math.ceil(time.time() + delay), last_second)
            process_at = datetime.fromtimestamp(wake, timezone.utc)
            try:
                await self._task.aenqueue(
                    continuation,
                    task_id=next_id,
                    queue=ctx.queue,
                    process_at=process_at,
                    max_retry=ctx.max_retry,
                    timeout=ctx.message.timeout,
                )
            except TaskIDConflictError:
                pass
            return
        # ObsoleteDelivery also falls through here so a redelivered terminal run
        # immediately recovers any lost successor promotion or waiter wakeup.
        if delivery.concurrency_key is not None:
            await self._publish_pending(delivery.concurrency_key)
        await self._wake_waiters(delivery.run_id)

    async def aclose(self) -> None:
        """Release resources acquired by this queue's worker."""
        try:
            with contextlib.suppress(ValueError):
                self._app._worker_maintenance.remove(self._reconcile)
            if self._app.tasks.get("spater.flow.deliver") is self._task:
                del self._app.tasks["spater.flow.deliver"]
        finally:
            await self.runner.aclose()
