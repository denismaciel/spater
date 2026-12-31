# Tasks and Workers

This guide covers the `Asynq` application API, task options, codecs, retries, cooperative cancellation, lifecycle hooks, periodic scheduling, batching groups, distributed rate limiting, and the low-level `Client`/`Worker` classes.

## Defining tasks (`@app.task`)

Register a sync or async function with `@app.task`:

```python
from dataclasses import dataclass
from spater import Asynq, TaskContext

app = Asynq("redis://localhost:6379/0")


@dataclass
class Email:
    to: str
    subject: str


# Explicit task name + default options
@app.task("email:send", queue="critical", max_retry=5, timeout=30)
async def send_email(email: Email, ctx: TaskContext) -> dict[str, bool]:
    return {"sent": True}


# Inferred name: "<module>.<qualname>" (e.g. "tasks.render_pdf")
@app.task
def render_pdf(doc_id: int) -> bytes:
    return b"%PDF-..."
```

- **Task names:** Passing a string (`@app.task("email:send")`) sets an explicit wire name (recommended for stability across refactors and Go interop). Omitting it defaults to `f"{fn.__module__}.{fn.__qualname__}"`. Registering two tasks with the same name on the same `Asynq` raises `ValueError`.
- **Payload & context parameter rules:**
  - A parameter annotated `TaskContext` — or an unannotated parameter named `ctx` — receives the active `TaskContext`.
  - The first positional parameter that is not the context parameter is the task payload.
  - Any additional required parameter (without a default value) raises `TypeError` at decoration time. Optional parameters with defaults, `*args`, and `**kwargs` are allowed.
- **Payloadless tasks:** A handler with no parameters — or only `ctx: TaskContext` — becomes `TaskDef[None, R]` and is enqueued with no payload argument:

```python
@app.task("maintenance:cleanup")
async def cleanup(ctx: TaskContext) -> None:
    ...

cleanup.enqueue()
await cleanup.aenqueue(process_in=60)
```

### Calling directly vs. enqueuing

`@app.task` returns a `TaskDef[PayloadT, ResultT]` wrapper:

| Call | Behavior |
| --- | --- |
| `await send_email(email, ctx)` / `render_pdf(42)` | Calls the underlying Python function directly (bypasses broker, middleware, and codecs). |
| `send_email.enqueue(email, **opts)` | Encodes payload and enqueues synchronously; returns `TaskInfo[ResultT]`. |
| `await send_email.aenqueue(email, **opts)` | Encodes payload and enqueues asynchronously; returns `TaskInfo[ResultT]`. |
| `await send_email.wait_result(info, timeout=10)` | Polls until completed (returns `ResultT`) or archived (raises `TaskFailed`). Requires `retention`. |
| `send_email.task(email, **opts)` | Builds a `Task` object without enqueuing (useful inside `@app.group_aggregator`). |
| `send_email.enqueue_statement(email, **opts)` | Builds a SQL `EnqueueStatement` for transactional Postgres enqueue (see [backends.md](./backends.md)). |

### Static typing guarantees

Spater ships inline types and `.pyi` stubs for its Rust extension. Payload types, result types, and keyword options (`Unpack[TaskOptions]` / `Unpack[EnqueueOptions]`) are checked statically by `mypy` and `ty`:

```python
send_email                                      # TaskDef[Email, dict[str, bool]]
info = send_email.enqueue(Email("a@b.c", "hi")) # TaskInfo[dict[str, bool]]
res = await send_email.wait_result(info)        # dict[str, bool]

send_email.enqueue("a@b.c")                     # type error: expected Email
send_email.enqueue()                            # type error: missing payload
cleanup.enqueue(123)                            # type error: payloadless task
send_email.enqueue(email, proces_in=60)         # type error: unknown option
```

## Task & enqueue options

Defaults set on `@app.task(...)` (`TaskOptions`) apply to every enqueue and can be overridden on `.enqueue(...)` / `.aenqueue(...)`, which also accept per-enqueue options (`EnqueueOptions`). Durations accept `float` (seconds) or `datetime.timedelta`.

### Task defaults (`TaskOptions`)

| Option | Type | Default | Notes |
| --- | --- | --- | --- |
| `queue` | `str` | `"default"` | Target queue name. |
| `max_retry` | `int` | `25` | Maximum failure retries before archiving. Negative values clamp to `0`. |
| `timeout` | `float \| timedelta` | `30m` (`1800s`) | Per-attempt execution timeout. Whole seconds; values in `(0, 1s)` raise `ValueError`, fractional values `>= 1s` round up, `0` means unset. Disabled by default if `deadline` alone is set. |
| `deadline` | `datetime` | None | Absolute UTC cutoff. Setting `deadline` alone disables the default 30-minute `timeout`. If both `timeout` and `deadline` are set, whichever expires earlier wins. |
| `unique` | `float \| timedelta` | None | Deduplication window for `(queue, task_type, payload)`. Must be `>= 1s` (`ValueError` otherwise). Raises `DuplicateTaskError` while a lock is active. When combined with `process_in`/`process_at`, the lock TTL covers the delay plus `unique`. Released early when the task finishes or is deleted. |
| `retention` | `float \| timedelta` | None (`0`) | How long to keep a completed task and its result before the janitor deletes it. Values in `(0, 1s)` raise `ValueError`. Required for `wait_result`. |
| `group` | `str` | None | Group key for batch aggregation. Cannot be empty or whitespace. |
| `headers` | `dict[str, str]` | `{}` | String metadata attached to the task. Per-call `headers` replaces task-default `headers`. The codec adds `"content-type"` unless already set. |
| `concurrency_key` | `str \| Callable[[P], str]` | None | Per-key serialization lane (Postgres and `memory://` only). `@app.task` accepts either a static string or a synchronous key function derived from the payload (e.g. `lambda p: f"ws:{p.workspace_id}"`); per-call `.enqueue(...)` accepts a `str` override or `None` to opt out. At most one task per key is `pending`, `active`, or `retry` across all workers; additional enqueues wait in `"queued"` state in FIFO order and are promoted automatically when the active owner completes or archives. Cannot be combined with `group`, `unique`, `process_at`, or `process_in`. |
| `coalesce` | `"keep_latest" \| "keep_first"` | None | Requires `concurrency_key`. Declaratively merges an incoming enqueue into the trailing `"queued"` coalescable task for the same key, queue, and task type (incrementing `TaskInfo.coalesced_count`) in pure Rust/SQL without touching the active/pending head. Pass `coalesce=None` on an enqueue to override a task default and create a FIFO barrier. |

### Enqueue-only options (`EnqueueOptions`)

| Option | Type | Default | Notes |
| --- | --- | --- | --- |
| `task_id` | `str` | Random UUIDv4 | Custom task ID (unique per queue). Collisions raise `TaskIDConflictError` without leaving a uniqueness lock behind. |
| `process_at` | `datetime` | None | Schedule execution at a specific UTC time (enqueues immediately if in the past). Mutually exclusive with `process_in`. |
| `process_in` | `float \| timedelta` | None | Schedule execution after a relative delay. Mutually exclusive with `process_at` (passing both raises `ValueError`). |

## Serialization & codecs

On the wire, asynq payloads are opaque `bytes`. Spater inspects the payload parameter's type annotation to select a codec automatically:

| Payload annotation | Codec | `content-type` header | Behavior |
| --- | --- | --- | --- |
| `bytes`, `bytearray`, `memoryview` | `RawCodec` | *(none)* | Passed through as raw bytes without encoding. |
| No payload parameter | `RawCodec` | *(none)* | Encodes empty `b""`. |
| Pydantic `BaseModel` (any class with `model_validate_json`) | `PydanticCodec` | `"application/json"` | Validates via `model_validate` / `model_validate_json` and dumps JSON. |
| `@dataclass` | `DataclassCodec` | `"application/json"` | Serializes to compact JSON; recursively reconstructs nested dataclasses, `list`/`tuple`/`set`, `dict`, and `T \| None`. |
| JSON primitives/containers or unannotated | `JsonCodec` | `"application/json"` | Compact UTF-8 JSON (`separators=(",", ":")`). |

- **Decode failures:** If `codec.decode(ctx.payload)` raises inside a worker, Spater wraps it in `SkipRetry` so malformed messages are archived immediately instead of retrying endlessly.
- **`CONTENT_TYPE` header:** Available as `spater.serde.CONTENT_TYPE` (`"content-type"`). Automatically set on enqueue when `codec.content_type` is non-empty and not already present in `headers`.
- **Result encoding:** Returning `None` stores no result; returning `bytes`/`bytearray`/`memoryview` stores raw bytes; returning anything else encodes to compact JSON. `wait_result()` decodes results using the handler's return annotation (`bytes` → `RawCodec`, dataclass → `DataclassCodec`, Pydantic → `PydanticCodec`, otherwise `JsonCodec`).

### Custom codecs

Implement the `Codec` protocol (`spater.serde.Codec`) and pass `codec=...` to `@app.task`:

```python
import msgpack
from spater.serde import Codec


class MsgpackCodec:
    content_type = "application/msgpack"

    def encode(self, value: object) -> bytes:
        return msgpack.packb(value)

    def decode(self, data: bytes) -> object:
        return msgpack.unpackb(data)


@app.task("metrics:ingest", codec=MsgpackCodec())
async def ingest(batch: dict[str, int]) -> None:
    ...
```

## Retries & error control

Handlers steer retry behavior by raising specific exceptions from `spater`:

| Exception raised | Counts against `max_retry`? | Effect |
| --- | --- | --- |
| Any normal exception | Yes | Retried using the configured `retry_delay`; archived once `retry_count >= max_retry`. |
| `Retry("msg", after=30)` | Yes (`failure=True` default) | Retried after `after` seconds (`float \| timedelta`, default `0`). Pass `failure=False` to skip counting as a failure. |
| `RateLimited("msg", after=5)` | No (`failure=False`) | Subclass of `Retry` (default `after=1`). Retried after `after` seconds without consuming `max_retry` or incrementing failed stats. |
| `SkipRetry("msg")` | — | Archived immediately with no further retries. |
| `RevokeTask("msg")` | — | Dropped immediately — neither retried nor archived. |
| `HandlerNotFound` | Yes | Raised automatically if a worker dequeues an unknown task type; retried so newly deployed workers can pick it up. |

### Retry backoff & `is_failure`

By default, Spater uses Sidekiq/asynq's exponential backoff (`spater.worker.default_retry_delay`):

```text
retried**4 + 15 + rand(0..30) * (retried + 1)  seconds
```

Override the delay globally on `Asynq(...)` or per task on `@app.task(...)`. A per-task `retry_delay` overrides the app default, and raising `Retry(after=...)` overrides both:

```python
from datetime import timedelta
from spater import Asynq, TaskContext

def linear_backoff(retried: int, exc: BaseException, ctx: TaskContext) -> float | timedelta:
    return (retried + 1) * 10

app = Asynq(
    "redis://localhost:6379/0",
    retry_delay=linear_backoff,
    is_failure=lambda exc: not isinstance(exc, ConnectionResetError),
)

@app.task("billing:charge", retry_delay=lambda retried, exc, ctx: 5)
async def charge(invoice_id: str) -> None:
    ...
```

When `is_failure(exc)` returns `False`, the task is retried without incrementing `retried` or counting as a failed task in queue stats.

## Context & cooperative cancellation

### `TaskContext` properties and methods

| Member | Type / Signature | Description |
| --- | --- | --- |
| `ctx.id` | `str` | Unique task ID. |
| `ctx.type` | `str` | Task type name. |
| `ctx.queue` | `str` | Queue the task was dequeued from. |
| `ctx.payload` | `bytes` | Raw wire payload bytes. |
| `ctx.headers` | `dict[str, str]` | Copy of task headers. |
| `ctx.retry_count` | `int` | Number of prior failed attempts (`0` on the first run). |
| `ctx.max_retry` | `int` | Configured maximum retries for this task. |
| `ctx.deadline` | `datetime` | Effective UTC deadline for this attempt. |
| `ctx.remaining()` | `float` | Seconds remaining until `ctx.deadline` (negative once passed). |
| `ctx.cancelled` | `bool` | `True` once cancellation, timeout, lease expiry, or shutdown is signaled. |
| `ctx.cancel_reason` | `str \| None` | Reason string when cancelled (`"deadline_exceeded"`, `"canceled"`, `"lease_expired"`, `"shutdown"`). |
| `ctx.raise_if_cancelled()` | `None` | Raises `DeadlineExceeded` if `cancel_reason == "deadline_exceeded"`, otherwise `TaskCanceled`. |
| `ctx.message` | `TaskMessage` | Underlying protobuf message. |
| `await ctx.write_result(data)` | `int` | Writes raw result bytes directly to the broker (visible while retained). |
| `ctx.write_result_sync(data)` | `int` | Sync equivalent of `write_result` for `def` handlers. |

### `current_task()`

Access the active `TaskContext` from helper functions without threading `ctx` through every signature (backed by `contextvars`, works in both async and sync handlers):

```python
from spater import current_task

def log_progress(step: str) -> None:
    ctx = current_task()
    print(f"task={ctx.id} attempt={ctx.retry_count + 1} step={step}")
```

Calling `current_task()` outside a running handler raises `RuntimeError`.

### Async vs. sync cancellation

Tasks are cancelled when their timeout/deadline expires (`DeadlineExceeded`), when cancelled via `Inspector.cancel_processing(task_id)` (`TaskCanceled`), when a worker loses its broker lease (`LeaseExpired`), or on worker shutdown:

- **Async handlers (`async def`):** Cancelled with `asyncio.CancelledError` at the next `await`. Use `try ... finally` if you need cleanup before exiting.
- **Sync handlers (`def`):** Python threads cannot be forcibly interrupted. Poll `ctx.cancelled` or call `ctx.raise_if_cancelled()` inside loops:

```python
@app.task("export:rows", timeout=60)
def export_rows(ids: list[int], ctx: TaskContext) -> int:
    processed = 0
    for row_id in ids:
        ctx.raise_if_cancelled()
        # ... process row ...
        processed += 1
    return processed
```

## Middleware, error hooks, and lifespan

### Middleware (`@app.middleware`)

Middleware must be `async def` and wraps every task execution. The first registered middleware is outermost:

```python
import time
from spater import TaskContext

@app.middleware
async def timing(ctx: TaskContext, call_next):
    started = time.perf_counter()
    try:
        return await call_next(ctx)
    finally:
        elapsed = time.perf_counter() - started
        print(f"{ctx.type} [{ctx.id}] finished in {elapsed:.3f}s")
```

To inject headers whenever tasks are enqueued (for example, trace IDs), register a sync hook with `@app.before_enqueue`:

```python
@app.before_enqueue
def attach_env(task_type: str, headers: dict[str, str]) -> None:
    headers.setdefault("x-service", "billing")
```

### Error hooks (`@app.on_error`)

Error handlers (sync or async) are called with `(ctx, exc)` on every failed attempt, including timeouts, cancellations, and lease expirations. Multiple hooks can be registered; exceptions raised inside an error hook are logged and ignored.

```python
@app.on_error
async def report_error(ctx: TaskContext, exc: BaseException) -> None:
    print(f"Task {ctx.type} ({ctx.id}) failed on attempt {ctx.retry_count + 1}: {exc!r}")
```

### Lifespan (`@app.lifespan`)

Use `@app.lifespan` to manage shared resources (database pools, HTTP clients) around `run_worker()` / `arun_worker()` and `run_scheduler()` / `arun_scheduler()`:

```python
from collections.abc import AsyncGenerator
from spater import Asynq

@app.lifespan
async def resources(app: Asynq) -> AsyncGenerator[None, None]:
    db = await connect_db()
    try:
        yield
    finally:
        await db.close()
```

You can also pass an async context manager factory directly via `Asynq(..., lifespan=my_lifespan)`.

## Periodic tasks

Decorate a registered task with `@app.periodic` (always placed **above** `@app.task`, or called as `app.periodic(...)(task_def)`):

```python
from dataclasses import dataclass

@dataclass
class ReportRequest:
    kind: str

@app.periodic("@every 30s")
@app.task("cache:prune")
async def prune_cache() -> None:
    ...

@app.periodic("CRON_TZ=Europe/Berlin 0 9 * * *", ReportRequest(kind="daily"), queue="reports")
@app.task("reports:send")
async def send_report(req: ReportRequest) -> None:
    ...
```

Supported `cronspec` formats:

- Fixed intervals: `@every 30s`, `@every 1h30m` (minimum `1s`).
- Standard 5-field cron expressions (`*/5 * * * *`, `0 9 * * 1-5`) and descriptors (`@hourly`, `@daily`, `@weekly`, etc.).
- Per-entry timezone overrides: prefix with `CRON_TZ=<IANA Zone>` (or `TZ=<IANA Zone>`), e.g. `CRON_TZ=America/New_York 0 8 * * 1-5`.

Run the scheduler alongside your workers:

```sh
spater scheduler tasks:app --location UTC
```

Or programmatically with `app.run_scheduler(location="UTC")` / `await app.arun_scheduler(location="UTC")`.

> **Important:** Every running scheduler instance enqueues its own entries independently. Run **one** scheduler instance per set of periodic tasks (use `unique=...` on the periodic entry if you want extra protection during restarts).

For dynamic schedules outside `Asynq`, use `spater.Scheduler` directly (`scheduler.register(...)`, `scheduler.unregister(entry_id)`, and optional `post_enqueue=` callback).

## Task grouping (batching)

Enqueue related tasks with a `group` key so workers can batch them into a single aggregated task:

```python
import json
from spater import Asynq, Task

app = Asynq("redis://localhost:6379/0")

@app.task("notify:user", group="digest")
async def notify_user(event: dict[str, str]) -> None:
    ...

@app.task("notify:digest")
async def send_digest(events: list[dict[str, str]]) -> None:
    print(f"Sending digest with {len(events)} events")

@app.group_aggregator
def merge_notifications(group: str, tasks: list[Task]) -> Task:
    events = [json.loads(t.payload) for t in tasks]
    return send_digest.task(events)
```

Group aggregation activates automatically when `@app.group_aggregator` is registered (sync or async). Tune when groups flush via worker options (`app.run_worker(...)` or `Worker(...)`):

| Worker option | Default | Behavior |
| --- | --- | --- |
| `group_grace_period` | `60` s | Flush once no new task has entered the group for this duration. |
| `group_max_delay` | `0` (disabled) | Flush once the oldest task in the group has waited this long, even if new tasks keep arriving. |
| `group_max_size` | `0` (unlimited) | Flush immediately once the group reaches this many tasks (aggregating up to `group_max_size` oldest tasks at a time). |

- **Delayed grouped tasks:** Tasks enqueued with both `group="..."` and `process_in`/`process_at` stay scheduled until due, then join their group for aggregation.
- **Aggregator errors:** If the aggregator raises (or fails to enqueue the merged task), the broker's recoverer reclaims the tasks back into the group so nothing is lost.

## Distributed rate limiting

`spater.rate.Semaphore` enforces a cross-worker concurrency limit (for example, capping concurrent calls to an external API) across Redis, Postgres, and `memory://` brokers:

```python
from spater import TaskContext
from spater.rate import Semaphore

openai_limit = Semaphore(app.redis_url, "openai", max_tokens=5)


@app.task("docs:summarize")
async def summarize(doc_id: str, ctx: TaskContext) -> None:
    async with openai_limit.hold(ctx, retry_after=3):
        # At most 5 tasks across all workers enter this block at once.
        ...


@app.task("docs:summarize-sync")
def summarize_sync(doc_id: str, ctx: TaskContext) -> None:
    with openai_limit.hold_sync(ctx, retry_after=3):
        ...
```

- When all tokens are in use, `hold()` / `hold_sync()` raises `RateLimited(..., after=retry_after)` (default `retry_after=1`), rescheduling the task without counting against `max_retry` or failed stats.
- Tokens are tied to `ctx.id` and automatically expire at `ctx.deadline` if a worker crashes before releasing.
- For manual control, use `await sema.acquire(ctx)` / `await sema.release(ctx)` (or `sema.acquire_sync(ctx.id, ctx.deadline)` / `sema.release_sync(ctx.id)`).
- **Go `x/rate` compatibility:** On Redis, tokens are stored under `asynq:sema:<scope>`, matching Go asynq's `x/rate` semaphore so Python and Go workers can share the same limit.

## Low-level API (`Client` & `Worker`)

Use `spater.Client` and `spater.Worker` directly when you want raw `bytes` payloads, custom routing, or a 1:1 equivalent to Go's `asynq.Client` and `asynq.Server` without the `Asynq` decorator layer:

```python
from spater import Client, TaskContext, Worker

client = Client("redis://localhost:6379/0")
info = client.enqueue("email:send", b'{"to":"a@b.c"}', queue="critical", max_retry=5)
# Async: info = await client.aenqueue("email:send", b'{"to":"a@b.c"}')

async def handle(ctx: TaskContext) -> bytes | None:
    if ctx.type == "email:send":
        return b"ok"  # bytes return values are stored as the task result
    raise ValueError(f"unknown task: {ctx.type}")

worker = Worker(
    handle,
    redis_url="redis://localhost:6379/0",
    queues={"critical": 6, "default": 3},
    concurrency=20,
)
worker.run_forever()  # or: await worker.run()
```

Key differences from `Asynq`:

- `Client.enqueue` / `aenqueue` take `(task_type: str, payload: bytes | None = None, **options)` directly with no automatic codec.
- `Worker(handler)` stores a handler's return value as the task result **only** if it is `bytes` / `bytearray` / `memoryview` (or call `await ctx.write_result(data)` / `ctx.write_result_sync(data)`).
- `worker.stop()` stops dequeuing new tasks while letting in-flight tasks finish (`SIGTSTP` triggers this); `worker.shutdown()` requests a graceful shutdown (`SIGTERM` / `SIGINT`). Both are thread-safe.

## Sync handlers & free-threaded Python (3.14t/3.15t)

Spater executes handlers according to their kind:

- **`async def` handlers** run concurrently as `asyncio.Task`s on the worker's event loop.
- **`def` (sync) handlers** run in the worker's `ThreadPoolExecutor` (`thread_pool_size` defaults to `concurrency * 2`, where `concurrency` defaults to CPU count), with `current_task()` propagated into each worker thread.

On standard CPython (with the GIL):

- Blocking I/O in `def` handlers and all Rust broker operations (Redis/Postgres I/O, dequeuing, leases, heartbeats) release the GIL and run concurrently.
- For CPU-bound Python work, scale across cores with `--processes N` (e.g. `spater worker tasks:app --processes 4`).

On **free-threaded CPython 3.14t and 3.15t**:

- Spater's prebuilt free-threaded wheels keep the GIL disabled (`Free Threading :: 3 - Stable`), so CPU-bound `def` handlers execute in parallel across CPU cores inside a single worker process without multi-process overhead.
