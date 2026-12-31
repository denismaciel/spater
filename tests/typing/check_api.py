"""Checked by mypy, never executed. `# type: ignore[...]` lines must
be errors (warn_unused_ignores turns a missing error into a failure)."""

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from spater import Asynq, Inspector, TaskContext, TaskDef, TaskInfo
from spater._core import TaskState
from spater.postgres import EnqueueStatement
from spater.testing import run_task
from typing_extensions import assert_type

app = Asynq()


@dataclass
class Email:
    to: str


@app.task("email:send", queue="critical", timeout=30)
async def send(email: Email, ctx: TaskContext) -> dict[str, bool]:
    return {"sent": True}


@app.task("email:keyed", concurrency_key=lambda email: f"email:{email.to}", coalesce="keep_latest")
async def send_keyed(email: Email) -> None:
    _ = email


@app.task
def render(n: int) -> bytes:
    return b""


@app.task("tick")
async def tick() -> None:
    pass


@app.task("ctx-only")
def ctx_only(ctx: TaskContext) -> int:
    return ctx.retry_count


@app.task("optional")
def optional(n: int | None) -> None:
    pass


async def check() -> None:
    assert_type(send, TaskDef[Email, dict[str, bool]])
    assert_type(render, TaskDef[int, bytes])
    assert_type(tick, TaskDef[None, None])
    assert_type(ctx_only, TaskDef[None, int])

    info = await send.aenqueue(Email("a@b.c"), process_in=timedelta(seconds=5), max_retry=3)
    assert_type(info, TaskInfo[dict[str, bool]])
    assert_type(info.concurrency_key, str | None)
    assert_type(info.coalesced_count, int)
    assert_type(await send.wait_result(info), dict[str, bool])
    assert_type(await app.wait_result(info), dict[str, bool])
    assert_type(render.enqueue(1).state, TaskState)

    keyed = await send.aenqueue(Email("a@b.c"), concurrency_key="user:1", coalesce="keep_latest")
    assert_type(keyed, TaskInfo[dict[str, bool]])
    await send_keyed.aenqueue(Email("a@b.c"))
    await send_keyed.aenqueue(Email("a@b.c"), coalesce=None)
    await send_keyed.aenqueue(Email("a@b.c"), concurrency_key=None)
    await app.client.aenqueue("x", b"1", concurrency_key="k", coalesce="keep_first")
    await send.aenqueue(Email("a@b.c"), concurrency_key="user:1", coalesce=lambda _q, inc: inc)  # type: ignore[arg-type]
    await app.client.aenqueue("x", b"1", concurrency_key="k", coalesce=lambda q, inc: q + inc)  # type: ignore[arg-type]
    insp = Inspector()
    assert_type(insp.get_queue_info("default").queued, int)
    assert_type(insp.list_queued_tasks("default"), list[TaskInfo[Any]])
    assert_type(insp.list_by_concurrency_key("k"), list[TaskInfo[Any]])
    assert_type(insp.list_by_concurrency_key("k", queue="default"), list[TaskInfo[Any]])
    assert_type(await insp.alist_by_concurrency_key("k"), list[TaskInfo[Any]])

    stmt = send.enqueue_statement(Email("a@b.c"), process_in=5, paramstyle="numeric")
    assert_type(stmt, EnqueueStatement[dict[str, bool]])
    assert_type(stmt.info, TaskInfo[dict[str, bool]])
    assert_type(tick.enqueue_statement().params, tuple[Any, ...])

    tick.enqueue()
    optional.enqueue()
    optional.enqueue(3)
    await run_task(render, 2)

    send.enqueue("not an email")  # type: ignore[arg-type]
    send.enqueue()  # type: ignore[call-arg]
    tick.enqueue(1)  # type: ignore[call-overload]
    send.enqueue(Email("a@b.c"), proces_in=5)  # type: ignore[call-arg]
    send.enqueue(Email("a@b.c"), timeout="30")  # type: ignore[arg-type]
    await app.client.aenqueue("x", b"", queue=1)  # type: ignore[arg-type]
    Inspector().list_tasks("default", "retrying")  # type: ignore[arg-type]
    send.enqueue_statement(Email("a@b.c"), unique=60)  # type: ignore[call-arg]
    send.enqueue_statement(Email("a@b.c"), concurrency_key="k")  # type: ignore[call-arg]
    send.enqueue_statement(Email("a@b.c"), paramstyle="qmark")  # type: ignore[arg-type]


@app.task("bad", proces_in=5)  # type: ignore[call-overload, untyped-decorator]
def bad() -> None:
    pass
