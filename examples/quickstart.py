"""End-to-end Spater task-queue quickstart.

Runs out of the box with zero external services using the in-process
``memory://`` broker:

    uv run --no-sync python examples/quickstart.py

You can also point the same code at Redis or Postgres:

    uv run --no-sync python examples/quickstart.py --url redis://localhost:6379/0
    uv run --no-sync python examples/quickstart.py --url postgres://postgres@localhost/spater
"""

from __future__ import annotations

import argparse
import asyncio
import threading
from dataclasses import dataclass
from datetime import timedelta

from spater import Asynq, Retry, TaskContext, TaskDef
from spater.testing import advance_time, drain, reset_memory


@dataclass
class Email:
    to: str
    subject: str
    body: str


@dataclass
class Receipt:
    message_id: str
    delivered_to: str
    attempts: int


def build_app(
    url: str,
) -> tuple[Asynq, TaskDef[Email, Receipt], TaskDef[Receipt, str], TaskDef[str, str]]:
    """Define an app with typed async, sync, and retried tasks."""
    app = Asynq(url)

    # Async handler with typed dataclass payload & return value.
    # `retention=60` keeps the completed result for 60s so callers can await `wait_result`.
    @app.task("email:send", retention=60)
    async def send_email(msg: Email, ctx: TaskContext) -> Receipt:
        print(f"  [email:send] sending {msg.subject!r} to {msg.to} (task_id={ctx.id[:8]}...)")
        await asyncio.sleep(0.01)
        return Receipt(
            message_id=f"msg-{ctx.id[:8]}",
            delivered_to=msg.to,
            attempts=ctx.retry_count + 1,
        )

    # Sync handler: Spater runs it automatically in the worker's thread pool.
    @app.task("receipt:format", retention=60)
    def format_receipt(receipt: Receipt) -> str:
        thread = threading.current_thread().name
        print(f"  [receipt:format] formatting on thread {thread!r}")
        return f"Receipt {receipt.message_id} -> {receipt.delivered_to} ({receipt.attempts} attempt(s))"

    # Transient failure: raise `Retry(..., after=...)` to steer the next retry delay explicitly.
    @app.task("webhook:deliver", max_retry=3, retention=60)
    async def deliver_webhook(target: str, ctx: TaskContext) -> str:
        attempt = ctx.retry_count + 1
        print(f"  [webhook:deliver] attempt {attempt} for {target}")
        if ctx.retry_count == 0:
            raise Retry("upstream 503 Service Unavailable", after=30)
        return f"200 OK from {target} on attempt {attempt}"

    return app, send_email, format_receipt, deliver_webhook


async def run_quickstart(url: str) -> None:
    is_memory = url.startswith("memory://")
    if is_memory:
        reset_memory(url)

    app, send_email, format_receipt, deliver_webhook = build_app(url)

    print(f"Broker: {url}\n")

    # 1. Immediate async + sync tasks
    print("1) Immediate async + sync tasks")
    email_info = await send_email.aenqueue(
        Email(to="ada@example.com", subject="Welcome", body="Hello from Spater!"),
    )
    await drain(app)
    receipt = await send_email.wait_result(email_info, timeout=5)
    print(f"   Typed result: {receipt}")

    summary_info = await format_receipt.aenqueue(receipt)
    await drain(app)
    summary = await format_receipt.wait_result(summary_info, timeout=5)
    print(f"   Sync result:  {summary}\n")

    # 2. Delayed scheduling with `process_in`
    print("2) Delayed task (process_in=5m)")
    delayed_info = await send_email.aenqueue(
        Email(to="grace@example.com", subject="Follow-up", body="Checking in!"),
        process_in=timedelta(minutes=5),
    )
    before = await app.inspector.aget_task_info("default", delayed_info.id)
    print(f"   Enqueued state: {before.state}")

    if is_memory:
        # On `memory://`, advance the broker clock instead of waiting 5 real minutes.
        advance_time(app, timedelta(minutes=5))
        due = await app.inspector.aget_task_info("default", delayed_info.id)
        print(f"   After advance_time(5m): {due.state}")
        await drain(app)
        delayed_receipt = await send_email.wait_result(delayed_info, timeout=5)
        print(f"   Delayed result: {delayed_receipt}\n")
    else:
        print(f"   Task {delayed_info.id} is scheduled on {url}; run `app.run_worker()` to process it when due.\n")

    # 3. Transient failure + explicit Retry(..., after=30)
    print("3) Transient failure retried with Retry(..., after=30)")
    hook_info = await deliver_webhook.aenqueue("https://hooks.example.com/events")
    await drain(app)
    retrying = await app.inspector.aget_task_info("default", hook_info.id)
    print(f"   After attempt 1: state={retrying.state!r}, retried={retrying.retried}, last_err={retrying.last_err!r}")

    if is_memory:
        advance_time(app, 30)
        await drain(app)
        hook_result = await deliver_webhook.wait_result(hook_info, timeout=5)
        print(f"   After advance_time(30s) + drain: {hook_result!r}")
        reset_memory(url)
    else:
        print(f"   Task {hook_info.id} will retry in 30s once a worker is running on {url}.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Spater task-queue quickstart.")
    parser.add_argument(
        "--url",
        default="memory://quickstart",
        help="Broker URL (default: memory://quickstart; also supports redis:// and postgres://).",
    )
    args = parser.parse_args()
    asyncio.run(run_quickstart(args.url))


if __name__ == "__main__":
    main()
