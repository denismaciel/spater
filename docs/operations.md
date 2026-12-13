# Operations & Production Guide

This guide covers running Spater in production: CLI commands, scaling workers, leases and graceful shutdown, queue management, observability, tuning, and troubleshooting.

---

## CLI reference

Spater installs the `spater` command (also runnable as `python -m spater`).

### Global options

| Option | Env var | Default | Description |
| --- | --- | --- | --- |
| `--log-level LEVEL` | `SPATER_LOG_LEVEL` | `info` | Python root log level (`debug`, `info`, `warning`, `error`) |
| `-V`, `--version` | — | — | Print the installed Spater version and exit |

### `spater worker`

Runs one or more worker servers for an `Asynq` app (`module:attribute`, or a zero-arg factory `module:create_app`):

```sh
spater worker myproj.tasks:app -q critical=6 -q default=3 -c 20
spater worker myproj.tasks:app --processes 4 --url postgresql://app@localhost/app
```

| Option | Default | Description |
| --- | --- | --- |
| `app` | *(required)* | Import target `module:attribute` returning an `Asynq` instance |
| `--url URL` / `--redis URL` | app's URL | Override the broker URL (`redis://`, `rediss://`, `unix://`, `postgres://`, `postgresql://`) |
| `-c`, `--concurrency N` | CPU count | Max concurrent in-flight tasks per worker process |
| `-q`, `--queue NAME[=WEIGHT]` | `default=1` | Repeatable queue selector and relative weight (weight defaults to `1`) |
| `--strict` | off | Strict priority order (drain higher-weight queues before checking lower ones) |
| `--shutdown-timeout SECS` | `8` | Seconds to wait for in-flight tasks on `SIGTERM`/`SIGINT` before requeuing |
| `--processes N` | `1` | Number of supervised worker processes (see [Scaling workers](#scaling-workers)) |

### `spater scheduler`

Enqueues `@app.periodic` tasks on cron schedules:

```sh
spater scheduler myproj.tasks:app --location Europe/Berlin --url redis://localhost:6379/0
```

| Option | Default | Description |
| --- | --- | --- |
| `app` | *(required)* | Import target `module:attribute` |
| `--url URL` / `--redis URL` | app's URL | Override the broker URL |
| `--location TZ` | `UTC` | Default IANA time zone for cron specs (overridable per entry with `CRON_TZ=...`) |

> Run **one** scheduler instance per set of periodic tasks; every running scheduler enqueues its own entries.

### `spater inspect`

Inspects and manages queues, tasks, servers, and schedulers. Outputs formatted JSON for read commands.

- Broker URL resolution: `--url` / `--redis` → `SPATER_URL` env var → `redis://127.0.0.1:6379/0`.
- Pagination flags: `--page` (default `1`), `--size` (default `30`).
- Force flag: `--force` (for `delete-queue`).

| Subcommand | Arguments | Description | Example |
| --- | --- | --- | --- |
| `queues` | — | List stats for all queues | `spater inspect queues` |
| `queue` | `<queue>` | Stats for one queue | `spater inspect queue critical` |
| `history` | `<queue> [days]` | Daily processed/failed counts (default `7` days) | `spater inspect history default 14` |
| `tasks` | `<queue> <state>` | List tasks in `pending`, `active`, `scheduled`, `retry`, `archived`, or `completed` | `spater inspect tasks default retry --size 50` |
| `task` | `<queue> <task_id>` | Detailed info for one task | `spater inspect task default <id>` |
| `servers` | — | Active worker processes and their in-flight tasks | `spater inspect servers` |
| `schedulers` | — | Registered periodic scheduler entries | `spater inspect schedulers` |
| `groups` | `<queue>` | Group names and pending counts in a queue | `spater inspect groups default` |
| `pause` | `<queue>` | Pause dequeuing from a queue | `spater inspect pause default` |
| `unpause` | `<queue>` | Resume dequeuing from a queue | `spater inspect unpause default` |
| `run` | `<queue> <task_id>` | Move a `scheduled`, `retry`, or `archived` task to `pending` now | `spater inspect run default <id>` |
| `archive` | `<queue> <task_id>` | Archive a task immediately | `spater inspect archive default <id>` |
| `delete` | `<queue> <task_id>` | Delete a non-active task | `spater inspect delete default <id>` |
| `cancel` | `<task_id>` | Send cancellation to an active task across all workers | `spater inspect cancel <id>` |
| `delete-queue` | `<queue>` | Delete an empty queue (add `--force` to delete non-empty) | `spater inspect delete-queue old --force` |

---

## Scaling workers

Spater combines an async Rust engine (`tokio`) with Python handler execution:

- **Async concurrency (`-c` / `concurrency=`):** controls how many tasks a single worker process runs concurrently (defaults to available CPU count). `async def` handlers run directly on the worker's `asyncio` event loop, so I/O-bound workloads scale well to dozens or hundreds per process.
- **Sync thread pool (`thread_pool_size=`):** `def` handlers run in a lazily created `ThreadPoolExecutor` (`spater-task-*` threads), preserving `current_task()` via `contextvars`. Defaults to `concurrency * 2`.
- **Multi-process supervisor (`--processes N`):** for CPU-bound Python on standard GIL CPython, run multiple processes:
  ```sh
  spater worker myproj.tasks:app --processes 4 -c 10
  ```
  Because Tokio worker threads cannot survive `os.fork()`, `spater.prefork.Supervisor` spawns fresh Python interpreters (`python -m spater ... --processes 1`). Each child is an independent asynq server with its own heartbeat, automatically restarted on crash (`1s` backoff), and receives forwarded `SIGTERM`/`SIGINT`/`SIGTSTP` signals.
- **Free-threaded CPython 3.14t / 3.15t:** Spater's Rust extension declares `gil_used = false` and ships dedicated free-threaded wheels. On 3.14t/3.15t, the GIL stays disabled and CPU-bound `def` handlers run truly in parallel across threads in a single process without needing `--processes`.

---

## Leases, timeouts & graceful shutdown

### Leases, heartbeats, and crash recovery

Spater guarantees **at-least-once** delivery through broker-side leases:

1. When a worker dequeues a task, the broker grants a **`lease_duration` (default `30s`)**.
2. Every **`heartbeat_interval` (`5s`)**, the worker publishes server/active-worker state (with a TTL of `2 * heartbeat_interval`) and extends the leases of all in-flight tasks.
3. If a broker write fails when a task finishes, the **syncer** (`sync_interval=5s`) retries the write until the task's lease expires.
4. If a worker crashes or loses broker connectivity, its leases expire. The **recoverer** loop (running every **`recoverer_interval=60s`** with a **`recoverer_skew=30s`** clock-skew buffer) finds tasks whose leases expired before `now - recoverer_skew` and retries or archives them according to the failure policy.

### Timeouts, deadlines & `cancel_grace`

- If neither `timeout` nor `deadline` is set on a task, Spater applies asynq's default **30-minute** timeout.
- A shared Rust watchdog monitors every in-flight task's deadline and lease. When a deadline passes or `cancel_processing` arrives, Rust emits a cancel event to Python:
  - `async def` handlers are cancelled with `asyncio.CancelledError` at their next `await`.
  - `def` handlers cannot be forcibly killed in Python; they should check `ctx.cancelled` or call `ctx.raise_if_cancelled()` periodically.
- If Python does not acknowledge the cancelled task within **`cancel_grace` (default `5s`)**, Rust records the failure (`DeadlineExceeded` or `TaskCanceled`) in the broker itself so the concurrency slot is not held indefinitely.

### Signals & graceful shutdown

| Signal | Behavior |
| --- | --- |
| `SIGTSTP` | Stops pulling new tasks (`worker.stop()`); in-flight tasks continue to completion. |
| `SIGTERM` / `SIGINT` | Graceful shutdown: stops the processor and forwarder, waits up to `shutdown_timeout` (default `8s`) for in-flight tasks to finish, then cancels and **requeues** any tasks still running back to `pending`, flushes background loops and clears server state (up to `5s` final-writes timeout), and exits. |

---

## Inspection & queue management

For scripts, admin endpoints, or bulk operations, use `spater.Inspector` (also available as `app.inspector`):

```python
from spater import Inspector

insp = Inspector("postgresql://app@localhost/app")  # or redis://...

# Queue stats & history
for q in insp.queues():
    info = insp.get_queue_info(q)
    print(q, f"pending={info.pending} active={info.active} retry={info.retry} archived={info.archived}")

# Inspect archived failures and replay them
for t in insp.list_archived_tasks("default", page=1, size=50):
    print(t.id, t.type, t.last_err)
    insp.run_task("default", t.id)

# Bulk operations (states: pending, scheduled, retry, archived, completed, aggregating)
insp.run_all_tasks("default", "archived")
insp.archive_all_tasks("default", "retry")
insp.delete_all_tasks("default", "completed")

# Pause/unpause, update payload, or cancel an active task
insp.pause_queue("default")
insp.update_task_payload("default", task_id, new_bytes)
insp.cancel_processing(active_task_id)
insp.unpause_queue("default")

# Fleet & scheduler inspection
servers = insp.servers()
entries = insp.scheduler_entries()
events = insp.list_scheduler_enqueue_events(entries[0].id) if entries else []
```

State-specific helpers on `Inspector`: `list_pending_tasks`, `list_active_tasks`, `list_scheduled_tasks`, `list_retry_tasks`, `list_archived_tasks`, `list_completed_tasks`, and `list_aggregating_tasks(queue, group)`. Async lookup is available via `await insp.aget_task_info(queue, task_id)`.

---

## Observability

### Prometheus metrics (`spater[metrics]`)

Install `spater[metrics]` (`prometheus-client>=0.20`) and register `QueueMetricsCollector`. It queries queue stats on scrape and exports standard Go asynq `x/metrics` names:

```python
from prometheus_client import REGISTRY, start_http_server
from spater import Inspector
from spater.metrics import QueueMetricsCollector

REGISTRY.register(QueueMetricsCollector(Inspector("redis://localhost:6379/0")))
start_http_server(9090)
```

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `asynq_tasks_enqueued_total` | Gauge | `queue`, `state` | Tasks per queue and state (`active`, `pending`, `scheduled`, `retry`, `archived`, `completed`, `aggregating`) |
| `asynq_queue_size` | Gauge | `queue` | Total tasks in queue |
| `asynq_queue_latency_seconds` | Gauge | `queue` | Age in seconds of the oldest pending task |
| `asynq_queue_memory_usage_approx_bytes` | Gauge | `queue` | Approximate broker memory usage for the queue |
| `asynq_tasks_processed` | Counter | `queue` | Cumulative processed tasks (succeeded + failed) |
| `asynq_tasks_failed` | Counter | `queue` | Cumulative failed tasks |
| `asynq_queue_paused_total` | Gauge | `queue` | `1` if queue is paused, `0` otherwise |

### OpenTelemetry tracing (`spater[otel]`)

Install `spater[otel]` (`opentelemetry-api>=1.25`) and call `instrument(app)` once at startup (both producers and workers):

```python
from spater.otel import instrument

instrument(app)  # optional: tracer_provider=my_provider
```

- **Producers:** a `before_enqueue` hook injects the active W3C trace context (`traceparent`, etc.) into task `headers`.
- **Workers:** middleware extracts the parent context and wraps each attempt in a `SpanKind.CONSUMER` span named `process <task_type>` with attributes:
  - `messaging.system="asynq"`
  - `messaging.destination.name=<queue>`
  - `messaging.message.id=<task_id>`
  - `asynq.task.type=<task_type>`
  - `asynq.task.retry_count=<retry_count>`

Unhandled exceptions mark the span with `StatusCode.ERROR`.

### Structured logging

Both Python and Rust components emit logs through Python's standard `logging` module under `spater.*` (including `spater.worker`, `spater.runtime`, `spater.prefork`, `spater.metrics`, and `spater.flow.*`).

Rust log levels are cached via `pyo3-log` for low overhead. If you reconfigure Python logging levels dynamically after importing `spater`, call `spater._core.reset_log_cache()` so Rust picks up the new levels (`spater` CLI calls this automatically).

---

## Tuning

### Postgres `pool_size`

- Broker pool: `Asynq(url, pool_size=16)` (default `16`). Reused across `app.client`, `app.inspector`, `app.worker()`, and `app.scheduler()`. Each worker backend also holds `1` dedicated `LISTEN` connection.
- Flow store pool: `Runner(url, pool_size=4)` / `FlowQueue(app, ..., pool_size=4)` (default `4` connections per store via `tokio-postgres`).
- Size pools against PostgreSQL `max_connections` × number of worker processes (e.g., 4 processes × 8 connections = 32 connections).

### Tokio thread count (`SPATER_TOKIO_THREADS`)

Spater starts one shared Tokio runtime per Python process for broker I/O and engine loops. By default it uses `available_parallelism().clamp(2, 4)` threads (between 2 and 4). Set `SPATER_TOKIO_THREADS=<positive int>` before starting Python to tune this for constrained containers (e.g., `SPATER_TOKIO_THREADS=2`) or very high I/O concurrency.

### Queue priority weights vs. `strict_priority`

- **Weighted (default):** `queues={"critical": 6, "default": 3, "low": 1}` normalizes weights by their GCD and performs weighted random sampling without replacement on each dequeue. `critical` is checked first ~6× as often as `low`, while `low` is never starved.
- **Strict (`strict_priority=True` / `--strict`):** always checks queues in descending weight order (`critical`, then `default`, then `low`). Use when lower-priority work must wait whenever higher-priority queues are non-empty.

### Engine background intervals

All `Engine` intervals can be passed as keyword arguments to `Worker(...)`, `app.worker(...)`, or `app.run_worker(...)`:

| Parameter | Default | Role |
| --- | --- | --- |
| `task_check_interval` | `1.0s` | Poll interval when queues are empty (Redis primary; Postgres fallback to `NOTIFY`) |
| `delayed_task_check_interval` | `5.0s` | How often the forwarder moves due `scheduled`/`retry` tasks to `pending` |
| `janitor_interval` | `8.0s` | How often expired `completed` tasks are deleted |
| `janitor_batch_size` | `100` | Max completed tasks deleted per queue per janitor tick |
| `recoverer_interval` | `60.0s` | How often expired-lease tasks and stale aggregation sets are recovered |
| `recoverer_skew` | `30.0s` | Clock-skew safety margin added on top of `lease_duration` (`30s`) |
| `health_check_interval` | `15.0s` | Broker `ping` frequency for `health_check` callbacks and maintenance hooks |

---

## Troubleshooting & FAQ

| Problem | Cause | Fix |
| --- | --- | --- |
| `wait_result()` raises `TaskNotFoundError` | Without `retention`, completed tasks are deleted immediately upon success. | Set `retention=timedelta(minutes=5)` (or seconds `>= 1`) on `@app.task(...)` or `enqueue(...)`. |
| `ValueError: timeout/retention/unique cannot be less than 1s` | Asynq stores durations in whole seconds (`0` means unset). | Pass a duration of at least `1` second (or `0` / `None` to unset). |
| Tasks stay in `active` after a worker is `SIGKILL`ed | Active tasks are held until their lease expires and the recoverer runs. | Wait up to `lease_duration` (30s) + `recoverer_skew` (30s) + `recoverer_interval` (60s) (up to ~2 min with defaults), or tune those intervals down for faster failover. |
| `TaskIDConflictError` vs. `DuplicateTaskError` | `TaskIDConflictError`: explicit `task_id=` already exists in the queue. `DuplicateTaskError`: a `unique=` lock is already held for that `(queue, task_type, payload)`. | Catch the specific exception, or omit `task_id` / adjust `unique` TTL depending on whether you want ID deduplication or payload deduplication. |
| `ValueError: unique tasks can't be enqueued by SQL` | `enqueue_statement()` inserts directly into `pyasynq_tasks` and cannot coordinate `pyasynq_unique_locks`. | Enqueue unique tasks via `task.enqueue(...)` / `task.aenqueue(...)`, or enforce uniqueness with an application table constraint in your transaction. |
| `ModuleNotFoundError` when running `spater worker pkg.tasks:app` | `spater` prepends `os.getcwd()` to `sys.path`, so the module must be importable from the current directory or environment. | Run from your project root, set `PYTHONPATH=src`, or install the project in editable mode (`uv sync`). |
| Sync (`def`) handler keeps running after timeout or `cancel` | Python threads cannot be forcibly interrupted from outside. | Check `ctx.cancelled` or call `ctx.raise_if_cancelled()` inside loops; ensure `cancel_grace` is appropriate for cleanup. |
| Rust worker logs don't reflect runtime log-level changes | `pyo3-log` caches Python logger levels. | Call `spater._core.reset_log_cache()` after calling `logging.basicConfig()` or `logger.setLevel(...)`. |

---

**Next:** [Getting Started](getting-started.md) · [Tasks & Workers](tasks-and-workers.md) · [Typed DAGs](flows.md) · [Backends](backends.md) · [Development](development.md)
