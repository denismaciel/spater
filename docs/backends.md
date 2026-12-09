# Backends

Spater selects its storage backend automatically from the broker URL passed to `Asynq`, `Client`, `Worker`, `Inspector`, `Scheduler`, `Semaphore`, or `spater.flow.Runner`.

## Comparison at a glance

| Feature | Redis (`redis://`, `rediss://`, `unix://`) | Postgres (`postgres://`, `postgresql://`) | Memory (`memory://<name>`) |
| --- | --- | --- | --- |
| Primary use case | High-throughput queues, Go asynq interop | Transactional outbox, single-DB ops, durable `spater.flow` | Unit & integration tests, local demos |
| Persistence | Redis RDB / AOF | PostgreSQL ACID tables | In-process only (non-persistent) |
| Transactional enqueue with app data | No | Yes (`enqueue_statement`) | No |
| Go asynq / `asynqmon` / `asynq` CLI | Yes (asynq v0.26 wire-compatible) | No | No |
| `spater.flow` durable DAG store | No | Yes (`spater[flow-postgres]`) | Yes (built-in SQLite `:memory:`) |
| Wakeup mechanism | Polling (`task_check_interval`) | `LISTEN`/`NOTIFY` + polling fallback | In-process `Notify` + virtual clock |
| Throughput (no-op tasks/s/worker) | ~20k/s | ~7k/s (shared commit when batching) | Memory-speed |

---

## Redis backend

Pass any standard Redis URL (default: `redis://127.0.0.1:6379/0`):

- `redis://[:password@]host[:port][/db]` — plaintext TCP
- `rediss://[:password@]host[:port][/db]` — TLS
- `unix:///path/to/redis.sock[?db=0]` — Unix domain socket

```python
from spater import Asynq

app = Asynq("redis://localhost:6379/0")
```

Every queue state transition runs as a single atomic Lua script on Redis, using a 5 s connect timeout and 10 s response timeout.

### Go asynq compatibility

On Redis, Spater uses the **Go asynq v0.26** key layout, Lua transition semantics, and protobuf `TaskMessage` format:

- Python and Go services can enqueue tasks for each other on the same queues.
- Existing tools—[asynqmon](https://github.com/hibiken/asynqmon) and the Go `asynq` CLI—inspect and manage Spater queues and workers out of the box.
- `spater.rate.Semaphore` matches Go asynq's `x/rate` Redis key format.

### Differences from Go asynq

Spater fixes a few edge cases relative to Go asynq v0.26:

1. **Non-failure retries preserve `max_retry`:** raising `RateLimited` (or returning `False` from `is_failure`) retries the task without incrementing the failure count or consuming `max_retry`.
2. **Sub-second `timeout` / `retention` rejected:** asynq stores durations in whole seconds where `0` means unset; Spater raises `ValueError` for values strictly between `0` and `1` second instead of silently truncating to `0`.
3. **Delayed grouped tasks:** tasks enqueued with both `process_in`/`process_at` and `group` join their group when due, and failed group aggregations are reclaimed back into their group.
4. **`delete_queue` completeness:** `delete_queue` accounts for `completed`, `aggregating`, and grouped tasks (`force=True` removes non-empty queues).
5. **Clean conflict & queue recovery:** `TaskIDConflictError` does not leave behind an orphaned uniqueness lock, and previously deleted queues automatically reappear when new tasks are enqueued into them.

---

## Postgres backend

Pass a `postgres://` or `postgresql://` URL anywhere a broker URL is accepted:

```python
from spater import Asynq

app = Asynq("postgresql://app:secret@localhost:5432/app")
```

TLS uses Mozilla root certificates via `rustls` with Postgres's default `sslmode=prefer` (automatically falling back to plaintext for local servers without TLS).

### Connection pooling & shared backend

- Each Rust Postgres backend (`PgRdb`) uses a `deadpool-postgres` pool defaulting to **`pool_size=16`** (plus 1 dedicated `LISTEN` connection when a worker starts).
- `Asynq(url, pool_size=...)` creates a single shared `_core.Backend` lazily and reuses it across `app.client`, `app.inspector`, `app.worker()`, and `app.scheduler()` automatically (as long as they use the app's URL without overriding `pool_size`).
- Standalone `Client`, `Inspector`, `Worker`, and `Scheduler` constructors also accept `pool_size=`.
- For `spater.flow`, `Runner(url, pool_size=4)` and `FlowQueue(app, ..., pool_size=4)` open a separate `psycopg` pool (default `4` connections) for the `flow_*` tables.

### Schema management

By default, Spater creates and migrates its Postgres tables automatically on first connect under a transaction-scoped advisory lock (`pg_advisory_xact_lock(hashtext('pyasynq_schema'))`), tracking applied versions in `pyasynq_schema_version`.

If you prefer managing DDL with Alembic, Django migrations, or raw SQL migrations, export the full schema script with `spater.postgres.schema_sql()`:

```python
from spater.postgres import schema_sql

print(schema_sql())
```

> **Storage table names:** Tasks live in `pyasynq_tasks` (alongside companion `pyasynq_*` tables such as `pyasynq_queues`, `pyasynq_unique_locks`, `pyasynq_stats`, `pyasynq_servers`, and `pyasynq_semaphores`). These SQL identifiers are intentionally kept stable across upgrades so existing queued tasks are preserved.

### Transactional outbox enqueue

The main advantage of Postgres is atomically committing a task alongside application state—if your transaction rolls back, the task is never visible to workers:

**With `psycopg` (`paramstyle="format"`, default `%s` placeholders):**

```python
stmt = send_email.enqueue_statement(Email("a@b.c", "Welcome"))
with conn.transaction():
    conn.execute("INSERT INTO users (email) VALUES (%s)", ("a@b.c",))
    conn.execute(stmt.sql, stmt.params)
```

**With `asyncpg` (`paramstyle="numeric"`, `$1` placeholders):**

```python
stmt = send_email.enqueue_statement(Email("a@b.c", "Welcome"), paramstyle="numeric")
async with conn.transaction():
    await conn.execute("INSERT INTO users (email) VALUES ($1)", "a@b.c")
    await conn.execute(stmt.sql, *stmt.params)
```

`enqueue_statement` (also available as a standalone `spater.postgres.enqueue_statement(task_type, payload, ...)` function) returns an `EnqueueStatement(sql, params, info)` supporting `queue`, `max_retry`, `task_id`, `timeout`, `deadline`, `process_at`, `process_in`, `retention`, `group`, and `headers`. It works with `psycopg`, `asyncpg`, Django, and SQLAlchemy `exec_driver_sql`. See [examples/postgres_outbox.py](../examples/postgres_outbox.py) and [examples/README.md](../examples/README.md) for a complete runnable example.

### Claiming & wakeups

- **Claiming:** workers claim batches of pending rows using `UPDATE ... FOR UPDATE SKIP LOCKED`, storing the same protobuf `TaskMessage` bytes as Redis alongside indexed state columns.
- **Instant wakeups:** database triggers on `pyasynq_tasks` register queues in `pyasynq_queues` and emit `pg_notify('pyasynq_pending', queue)`—including for tasks inserted via `enqueue_statement` in your own transactions. Workers maintain a `LISTEN` connection (also listening on `pyasynq_cancel` for `cancel_processing`) and keep `task_check_interval` polling as a fallback across reconnects.

### Trade-offs

- Go asynq, `asynqmon`, and the Go `asynq` CLI only support the Redis layout. Use `spater inspect` or `spater.Inspector` with Postgres.
- **Unique tasks** (`unique=...`) cannot be enqueued via `enqueue_statement` (they require Spater's `pyasynq_unique_locks` table); enqueue them through `task.enqueue(...)` / `task.aenqueue(...)` instead.
- Raw throughput is lower than Redis (~7k no-op tasks/s per worker vs ~20k/s on Redis), though batching multiple `enqueue_statement` inserts inside one transaction shares a single commit.

---

## In-memory backend & testing

A `memory://<name>` URL opens an in-process broker with no Redis or Postgres dependency:

- Every `Asynq`, `Client`, `Worker`, `Inspector`, `Scheduler`, `Semaphore`, and `spater.flow.Runner` in the **same process** using the exact same `memory://<name>` URL shares one store.
- Nothing is written to disk.

### `spater.testing` toolkit

```python
from datetime import timedelta
from spater import Asynq
from spater.testing import (
    advance_time,
    drain,
    make_context,
    memory_url,
    reset_memory,
    run_task,
)

# 1. Unit-test a handler directly (runs through app middleware, no broker)
result = await run_task(send_email, Email("a@b.c", "hi"))
assert result == {"sent": True}

# 2. Integration-test scheduling, retries, and workers in-process
app = Asynq(memory_url())  # unique memory://<uuid> URL per test

info = await report.aenqueue(process_in=timedelta(hours=1))
advance_time(app, timedelta(hours=1))  # move virtual clock forward without sleeping
await drain(app)                       # run real worker until pending & active are empty

reset_memory(app.redis_url)            # optional cleanup (or reset_memory() for all)
```

| Helper | Purpose |
| --- | --- |
| `memory_url(name=None)` | Returns `memory://<name>` (or a fresh random UUID name for test isolation). |
| `run_task(task, payload=None, **context)` | Executes a `TaskDef` in-process through `app.handle` (including middleware) and returns the decoded result; exceptions propagate. |
| `drain(app, *, queues=None, timeout=30, **worker_options)` | Starts a real worker and shuts it down once all queues have zero `pending` and `active` tasks. Does **not** wait for future `scheduled` or `retry` tasks. |
| `advance_time(broker, by)` | Moves the virtual clock of a `memory://` URL (or `Asynq` app) forward by `float` seconds or `timedelta`. Advances both the broker and `spater.flow` memory stores. |
| `reset_memory(url=None)` | Drops the in-memory broker and `spater.flow` store for `url`, or all of them if `url=None`. |
| `make_context(task_type="test", payload=b"", *, id=None, queue="default", headers=None, retried=0, max_retry=25, timeout=timedelta(minutes=30))` | Builds a `TaskContext` for calling low-level handlers directly. |

### Virtual clock vs. real time

When using `advance_time(broker, by)` on a `memory://` store:

- **Follows the virtual clock:** scheduled/retry `process_at` due times, completed-task `retention` expiration, `unique` lock TTLs, group aggregation timers, and `spater.flow` `sleep` / retry backoffs.
- **Stays on real wall-clock time:** task `timeout` / `deadline` enforcement, worker task leases, and `Scheduler` cron schedules.

---

**Next:** [Getting Started](getting-started.md) · [Tasks & Workers](tasks-and-workers.md) · [Typed DAGs](flows.md) · [Operations](operations.md)
