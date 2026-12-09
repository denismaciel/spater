# Getting Started

Spater is a distributed task queue and typed DAG runner for Python backed by Redis or Postgres, with its core engine written in Rust.

## Installation

Spater requires **Python 3.10+**. Prebuilt wheels are published for Linux (x86-64 and ARM64, glibc and musl) and macOS (x86-64 and Apple Silicon), including free-threaded CPython **3.14t** and **3.15t** — no Rust compiler needed.

```sh
uv add spater
```

Or with `pip`:

```sh
pip install spater
```

### Optional extras

| Extra | Purpose | Install (`uv`) | Install (`pip`) |
| --- | --- | --- | --- |
| `flow-postgres` | Postgres store for `spater.flow` DAG runs (`psycopg>=3.2`) | `uv add "spater[flow-postgres]"` | `pip install "spater[flow-postgres]"` |
| `metrics` | Prometheus collector (`spater.metrics.QueueMetricsCollector`) | `uv add "spater[metrics]"` | `pip install "spater[metrics]"` |
| `otel` | OpenTelemetry tracing (`spater.otel.instrument`) | `uv add "spater[otel]"` | `pip install "spater[otel]"` |

For pinned installations from GitHub Releases (with `SHA256SUMS` and a flat package index), see [development.md](./development.md#installing-from-github-releases).

## Your first task in 30 seconds

You do not need Redis or Postgres to try Spater. Pass a `memory://` URL to `Asynq` to use the built-in in-process broker, and call `drain()` from `spater.testing` to run a real worker until the queues are empty.

Save this as `quickstart.py`:

```python
import asyncio
from dataclasses import dataclass

from spater import Asynq, TaskContext
from spater.testing import drain

app = Asynq("memory://quickstart")


@dataclass
class WelcomeEmail:
    to: str
    name: str


@app.task("email:welcome", retention=60)
async def send_welcome(email: WelcomeEmail, ctx: TaskContext) -> dict[str, str]:
    print(f"[{ctx.id}] Sending welcome email to {email.name} <{email.to}>")
    return {"status": "sent", "to": email.to}


async def main() -> None:
    info = await send_welcome.aenqueue(WelcomeEmail("ada@example.com", "Ada"))
    await drain(app)
    result = await send_welcome.wait_result(info, timeout=5)
    print("Result:", result)


if __name__ == "__main__":
    asyncio.run(main())
```

Run it:

```sh
uv run quickstart.py
```

What happened:

1. `@app.task` inspected `send_welcome`'s type hints and automatically chose a JSON dataclass codec for `WelcomeEmail`.
2. `await send_welcome.aenqueue(...)` serialized the payload and placed the task into the in-process `"default"` queue.
3. `await drain(app)` started a real Spater worker, decoded `WelcomeEmail`, ran the handler with a `TaskContext`, stored the returned dict (because `retention=60` kept the completed task for 60 seconds), and shut down cleanly.
4. `await send_welcome.wait_result(info, timeout=5)` fetched and decoded the stored result.

## Switching to Redis or Postgres

Moving from `memory://` to a durable broker requires changing only the URL passed to `Asynq(...)`.

Create `tasks.py`:

```python
# tasks.py
from dataclasses import dataclass

from spater import Asynq, TaskContext

# Pick Redis:
app = Asynq("redis://localhost:6379/0")

# Or Postgres (creates its schema automatically on first connect):
# app = Asynq("postgresql://app@localhost/app")


@dataclass
class WelcomeEmail:
    to: str
    name: str


@app.task("email:welcome", queue="critical", max_retry=5, timeout=30, retention=300)
async def send_welcome(email: WelcomeEmail, ctx: TaskContext) -> dict[str, str]:
    print(f"[{ctx.id}] Sending welcome email to {email.name} <{email.to}>")
    return {"status": "sent", "to": email.to}
```

### Start a worker

Run the worker CLI pointing to `module:attribute`:

```sh
spater worker tasks:app
```

Configure queues, weights, concurrency, or multiple processes as needed:

```sh
spater worker tasks:app -q critical=6 -q default=3 -c 20
spater worker tasks:app --processes 4
```

You can also override the broker URL from the CLI with `--redis <url>` (works for Redis or Postgres URLs).

### Enqueue tasks from Python

Import the task definition anywhere in your application and enqueue synchronously or asynchronously:

```python
from datetime import timedelta

from tasks import WelcomeEmail, send_welcome

# Sync (releases the GIL while waiting on the broker)
info = send_welcome.enqueue(WelcomeEmail("ada@example.com", "Ada"))
print(info.id, info.queue, info.state)

# Async, delayed by 60 seconds
async def schedule_welcome() -> None:
    info = await send_welcome.aenqueue(
        WelcomeEmail("grace@example.com", "Grace"),
        process_in=timedelta(seconds=60),
    )
    print(info.id, info.state, info.next_process_at)
```

## Returning results

By default, completed tasks are deleted immediately on success to keep broker memory low. To read a task's return value with `wait_result`, set `retention` (at least 1 second) either on `@app.task` or on the individual enqueue call:

```python
from spater import TaskFailed

@app.task("report:build", retention=300)
async def build_report(day: str) -> dict[str, int]:
    return {"rows": 42}
```

Then await `wait_result` with the `TaskInfo` returned by `.enqueue()` / `.aenqueue()`:

```python
info = await build_report.aenqueue("2026-11-18")  # or pass retention=300 per call

try:
    result = await build_report.wait_result(info, timeout=30)
except TaskFailed as exc:
    # The task exhausted its retries (or raised SkipRetry) and was archived.
    print("Task archived:", exc, "after retries:", exc.info.retried)
except TimeoutError:
    # The task did not finish within 30 seconds (still pending/active/retry).
    print("Still waiting on task:", info.id)
```

> **Note:** If you call `wait_result` on a task without `retention`, the completed task is already deleted by the time it is polled and `TaskNotFoundError` is raised. You can also call `await app.wait_result(info, timeout=30, poll_interval=0.1)` to customize the polling interval.

## Where to go next

- **[Tasks and Workers](./tasks-and-workers.md)** — full reference for `@app.task`, options, serialization codecs, retries, cancellation, middleware, periodic scheduling, batching groups, distributed rate limiting, and low-level `Client`/`Worker` APIs.
- **[Typed DAGs (`spater.flow`)](./flows.md)** — build, validate, and run durable multi-step workflows with branching, mapping, retries, and idempotency.
- **[Backends](./backends.md)** — Redis wire compatibility with Go asynq, Postgres transactional enqueue (`enqueue_statement`), schema management, and `memory://` testing helpers.
- **[Operations](./operations.md)** — CLI commands, `Inspector`, prefork workers, graceful shutdown, Prometheus metrics, OpenTelemetry tracing, and logging.
- **[Examples](../examples/README.md)** — runnable sample apps and workflow examples.
