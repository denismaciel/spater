# Typed DAGs (`spater.flow`)

`spater.flow` defines, validates, renders, and executes typed workflow DAGs.

## Why `spater.flow`

In `spater.flow`, business functions remain plain Python with standard type annotations and **zero Spater imports**. A separate wiring module connects them with `@Job.define(...)`, `Builder`, and explicit `Ref[T]` handles:

- **Pure business code:** unit-test functions directly without mocking a workflow framework.
- **Definition-time validation:** parameter types, `Ref` scopes, exhaustive branches, dependency providers, retries, and serializability are checked as soon as the job is defined—before any run starts.
- **Automatic parallelism:** independent steps execute concurrently up to `Runner(..., concurrency=...)`.
- **Durable resumption:** every step commits its typed output; crashes and broker redeliveries skip completed steps and replay interrupted ones with the same `ctx.idempotency_key` and original deadline.
- **Built-in visualization:** project any validated `Job` (or saved historical run) to Mermaid or Graphviz DOT.

See [examples/flow_quickstart.py](../examples/flow_quickstart.py), [examples/flows/jobs.py](../examples/flows/jobs.py), and [examples/flows/GRAPHS.md](../examples/flows/GRAPHS.md) for runnable examples.

---

## Defining a job

Decorate a wiring function with `@Job.define(name, *, provides=())`. The function takes `(f: Builder)` or `(f: Builder, arg: Ref[InT])` and optionally returns a `Ref[OutT]` (or `None`):

```python
from datetime import timedelta
from spater.flow import Builder, Job, Ref

@Job.define("archived_report")
def ARCHIVED_REPORT(f: Builder, day: Ref[Day]) -> Ref[Report]:
    # Both steps depend only on `day`, so they run concurrently.
    f.step(reports.extract, day)
    archive = f.step(reports.extract_archive, day)
    # `transform` waits for `archive` automatically via its Ref dependency.
    return f.step(reports.transform, day, archive)
```

### Step options and ordering

```python
rows = f.step(
    reports.extract,
    day,                         # positional Ref args
    kwargs={"mode": mode_ref},   # keyword Ref args
    name="extract_primary",      # required if the same function is used twice in a job
    timeout=timedelta(minutes=10),
    after=preflight,             # ordering dependency without passing a value (Ref or list[Ref])
    retry=...,                   # Retry policy (see below)
    catch={...},                 # convert terminal exceptions into typed values
    meta={"pool": "gpu"},        # JSON-serializable hints for middleware / custom executors
)
```

- **Parallel by default:** two nodes with no data or `after=` dependency run concurrently.
- **Ordering without data flow:** pass `after=ref` or `after=[ref1, ref2]` when step B must wait for step A without consuming A's output.
- **Duplicate function names:** node IDs default to `fn.__name__`. If a job calls the same function more than once, pass `name="..."` to disambiguate.
- **Sync and async steps:** step functions may be `def` (executed in a worker thread) or `async def` (awaited on the event loop).

### Static validation & definition snapshot

`@Job.define(...)` validates the entire DAG immediately and raises `FlowError` listing **all** detected `Problem(code, where, message)` entries at once. A validated `Job` captures an immutable definition snapshot:

| Member | Description |
| --- | --- |
| `job.version` | 12-character SHA-256 prefix of the DAG shape and signatures (excludes function bodies) |
| `job.digest` | Full 64-character SHA-256 hex digest of the definition |
| `job.to_json(indent=2)` | Canonical JSON string of the definition snapshot |
| `job.to_dict()` | Parsed dictionary form of the definition |
| `job.graph()` | Projected `Graph` ready for `.to_mermaid()` or `.to_dot()` |

---

## Control flow

### Exhaustive typed branching (`f.branch`)

`f.branch(subject, cases, *, name=None, after=None)` routes on the runtime class of a union `Ref`. Every class in the union must have a case, and no extra or overlapping classes are allowed. Each arm receives `(arm_builder, narrowed_ref)`:

```python
@Job.define("onboard", provides=[MAILER])
def ONBOARD(f: Builder, account: Ref[Account]) -> Ref[Activation]:
    mailbox = f.step(ob.create_mailbox, account)
    documents = f.step(ob.fetch_documents, account)
    score = f.step(ob.credit_check, account)
    outcome = f.step(ob.activate, account, mailbox, documents, score)
    return f.branch(
        outcome,
        {
            Activation: lambda _, act: act,
            CreditDeclined: lambda b, _: b.fail("credit score below minimum"),
            MissingDocuments: lambda b, _: b.fail("no documents supplied"),
        },
    )
```

- **Return types:** surviving arms (arms that do not call `b.fail(...)`) must either all return a `Ref` (yielding the union of their types) or all return `None`.
- **Terminal failure (`b.fail`):** ends the current path as `Failed(run_id, node_id, reason)`. At least one path through the job must be able to reach completion (`never-succeeds` error otherwise).

### Fan-out / fan-in (`f.map`) and child jobs (`f.call`)

`f.map(child_job, items, *, max_parallel=None, name=None, after=None)` runs one durable child invocation of `child_job` per element of `items: Ref[list[T]]` and joins results in input order as `Ref[list[ChildOutT]]` (or `Ref[None]` if the child returns `None`):

```python
asks = f.step(q.carriers, sub)                        # Ref[list[CarrierAsk]]
quotes = f.map(CARRIER_QUOTE, asks, max_parallel=10)  # Ref[list[Quote | NoQuote]]
rec = f.step(q.compare, sub, quotes)
```

- **Concurrency behavior:** `max_parallel` bounds total in-flight children (including children currently parked in `sleep` or retry backoff). Active concurrent execution is bounded by `min(runner.concurrency, max_parallel or len(items))`, and all individual step executions share the runner's `concurrency` semaphore.
- **Child failure:** if any mapped child fails, the map node fails and remaining active children are cancelled.
- **Single child job (`f.call`):** use `f.call(child_job, arg)` (or `f.call(child_job)` when the child takes no input) to invoke a reusable sub-job once.

### Handling child failures

Use `f.try_call(job, arg)` when the parent can continue after a child fails. The output is
`Ref[Succeeded[T] | Failed]`. Use `f.map_settled(job, items, max_parallel=4)` for a batch.
It joins all children in input order as `Ref[list[Succeeded[T] | Failed]]`, including
`Succeeded[None]` for children that return no value. An empty batch yields an empty list.

```python
from spater.flow import Builder, Failed, Job, Ref, Succeeded

def collect(outcomes: list[Succeeded[Quote] | Failed]) -> list[Quote]:
    return [outcome.value for outcome in outcomes if isinstance(outcome, Succeeded)]

@Job.define("compare_available_quotes")
def AVAILABLE(f: Builder, asks: Ref[list[CarrierAsk]]) -> Ref[list[Quote]]:
    outcomes = f.map_settled(CARRIER_QUOTE, asks, max_parallel=4)
    return f.step(collect, outcomes)
```

A single outcome can also drive `f.branch` with `Succeeded` and `Failed` as case keys.
Each outcome has a `run_id`. Success carries `value`, and failure carries `node_id` and
`reason`. Children run their own retries and failure handlers. A failed child remains
failed in run history. The parent decides whether its own result is acceptable.

Both operations share the parent's execution capacity and cancellation. The same
`name`, `after`, and map admission rules as `call` and `map` apply. Redelivery restores
terminal children. Cancellation and storage errors still interrupt execution.
Use the original `call` or `map` for required work. Their failure behavior and definition
digests are unchanged.

### Durable sleep (`f.sleep`)

`f.sleep(duration, *args, kwargs=None, name=None, after=None)` pauses the branch for either a fixed positive `timedelta` or a synchronous, named, pure function returning `timedelta`:

```python
window = f.sleep(lr.until_request_window, policy, name="wait_request_window")
pending = f.step(lr.send_request, policy, after=window)
waited = f.sleep(timedelta(days=2), name="wait_after_reminder", after=pending)
```

Duration functions cannot request dependency providers. Under `FlowQueue`, parked sleeps release the worker slot and schedule a continuation message at the wake time; under direct `Runner`, they wait asynchronously (and obey `spater.testing.advance_time` on `memory://` stores).

### Retries (`Retry`) and exception conversion (`catch`)

`Retry` handles both **raised exceptions** and **returned domain outcomes**:

```python
from datetime import timedelta
from spater.flow import Retry

asked = f.step(
    q.send_ask,
    ask,
    retry=Retry(
        on=TimeoutError,              # class or tuple of Exception and/or return-type classes
        max=3,                        # total attempts (1 initial + up to 2 retries)
        after=timedelta(seconds=2),   # base delay before first retry
        backoff=2.0,                  # exponential multiplier (default 1.0)
        max_delay=timedelta(minutes=1),
        unless=PermanentError,        # Exception class, tuple, or named predicate (exc) -> bool
        defer=rate_limit_delay,       # named (exc) -> timedelta | None; does not consume `max`
        max_defer=100,                # cap on non-failure deferrals (default 100)
    ),
    catch={TimeoutError: q.carrier_unavailable},  # sync converter widening Ref type to R | NoQuote
)
```

- **`max` is total attempts:** `max=3` tries the step up to 3 times total (retried after attempts 1 and 2).
- **Retrying returned outcomes:** include a member of the step's return union in `on=` (e.g., `Retry(on=StillPending, max=5, after=timedelta(seconds=10))`). If the final attempt still returns that value, the step succeeds with it so a downstream `f.branch` can handle it.
- **`defer`:** return a `timedelta` from `defer(exc)` to postpone and retry (for example on HTTP 429 rate limits) without counting against `max`, up to `max_defer` deferrals.
- **`catch`:** after retries are exhausted (or for non-retried exceptions), a matching sync converter `(exc) -> C` turns the exception into a typed output value instead of failing the run.

### Failure compensation (`f.on_fail`)

Declare at most one durable cleanup step at the root scope of a job with `f.on_fail(fn, *args, kwargs=None, name=None, timeout=None)`. It may accept job input `Ref`s, configured providers, and an optional parameter annotated `FlowFailure` (`run_id`, `node_id`, `reason`). It cannot reference step outputs.

### Step metadata (`meta={...}`)

Pass `meta={"queue": "gpu", "cost_tier": "high"}` on `f.step(...)`. Keys must be strings and values must be JSON-serializable. Metadata is frozen onto `StepCall.meta` so middleware or a custom `StepExecutor` can route, tag, or instrument specific steps.

---

## Dependency injection (`provides=`)

Steps declare runtime dependencies (database pools, HTTP clients, idempotency tokens) as normal typed parameters. Wire them at the job level with `PerWorker` and `PerStep`:

```python
from collections.abc import AsyncIterator
from spater.flow import Builder, Context, Job, PerStep, PerWorker, Ref

async def open_db() -> AsyncIterator[Db]:
    db = await connect_db()
    try:
        yield db
    finally:
        await db.close()

def write_token(ctx: Context) -> ReportWrite:
    return ReportWrite(ctx.idempotency_key)

@Job.define("nightly_report", provides=[PerWorker(open_db), PerStep(write_token)])
def NIGHTLY(f: Builder, day: Ref[Day]) -> Ref[Report]:
    rows = f.step(reports.extract, day)
    report = f.step(reports.transform, day, rows)
    f.step(reports.load, report)  # `db: Db` and `write: ReportWrite` are injected automatically
    return report
```

| Provider | Signature | Lifecycle |
| --- | --- | --- |
| `PerWorker(fn)` | `() -> T`, `async () -> T`, `() -> Iterator[T]`, or `async () -> AsyncIterator[T]` | Lazily built once per `LocalExecutor` (worker/runner); generator providers run teardown on `await runner.aclose()` / `await queue.aclose()`. |
| `PerStep(fn)` | `(ctx: Context) -> T` or `async (ctx: Context) -> T` (direct return, no generators) | Invoked per step execution with `Context(run_id, idempotency_key)`. |

Providers must supply a class or `NewType` (never `None` or a union), and no two providers in a job may supply ambiguous types for the same parameter.

---

## Running jobs

Flow storage requires a `memory://<name>` URL or a Postgres DSN (`postgres://` / `postgresql://`). Redis is not a flow state store.

### Direct execution (`Runner`)

Use `Runner` as an async context manager so `PerWorker` resources and database connections close cleanly:

```python
from spater.flow import Failed, Runner, Succeeded

# In-memory store (great for scripts and tests)
async with Runner("memory://reports", concurrency=4) as runner:
    result = await runner.run(ARCHIVED_REPORT, Day("2026-11-18"))
    if isinstance(result, Succeeded):
        print(result.value)  # typed as Report
    elif isinstance(result, Failed):
        print(result.node_id, result.reason)
```

For durable storage, pass a Postgres URL to `Runner`.

```python
async with Runner("postgresql://app@localhost/app", concurrency=10, pool_size=4) as runner:
    result = await runner.run(NIGHTLY, Day("2026-11-18"))
```

`Runner` creates `flow_definitions`, `flow_runs`, and `flow_node_runs` automatically on first use under a Postgres advisory lock.

As of 0.8, the native engine performs workflow I/O on Tokio. The existing tables,
JSON records and delivery generations carry over. Existing `flow-postgres`
requirements still resolve, but no longer install psycopg. Applications that
import psycopg themselves should declare it directly.

The workflow store uses the [broker's PostgreSQL connection settings](backends.md#postgres-backend)
and a separate pool of up to four connections by default. Check any libpq-specific
URL options before upgrading. PostgreSQL errors surface as `spater.PostgresError`.
Use the runner as an async context manager or call `await runner.aclose()` when
finished. Cancellation waits for the current transaction to settle.

### Queued execution on Spater workers (`FlowQueue`)

`FlowQueue` dispatches whole workflow runs onto Spater workers using an `Asynq` app backed by Postgres or `memory://`:

```python
from datetime import timedelta
from spater import Asynq
from spater.flow import FlowQueue

app = Asynq("postgresql://app@localhost/app")
queue = FlowQueue(
    app,
    [NIGHTLY, ARCHIVED_REPORT],
    concurrency=10,
    delivery_timeout=timedelta(days=1),  # default: 24h per active delivery slice
    delivery_max_retry=3,                # default: 3 transport retries
    pool_size=4,
)

# Producer side
run_id = await queue.enqueue(
    NIGHTLY,
    Day("2026-11-18"),
    run_id="nightly-2026-11-18",
    on_duplicate="use_existing",
    queue="reports",
)

# Cancel a queued or active run (and drop its broker task)
await queue.cancel(run_id, queue="reports")

# Inspect via queue.runner
history = await queue.runner.inspect(run_id)

# On shutdown (after stopping the worker)
await queue.aclose()
```

Key `FlowQueue` details:
- **Matching versions:** producers and workers must register the same `Job` versions (matched by `(job.name, job.digest)`).
- **Parked runs free workers:** when a run hits `f.sleep(...)` or a retry backoff, the delivery parks and schedules a continuation task for the wake time. Parked time does not count against `delivery_timeout`.
- **Reconciliation:** `FlowQueue` registers a worker maintenance hook to detect archived or missing broker deliveries and mark orphaned runs failed.

### Per-key serialization and coalescing

Declare a job's serialization lane directly on `@Job.define(...)` — or pass `concurrency_key=` / `coalesce=` per call on `FlowQueue.enqueue(...)`, `f.call(...)`, or `f.try_call(...)` — to guarantee at most one active run per key across all workers:

```python
def workspace_key(batch: Batch) -> str:
    return f"workspace:{batch.workspace_id}"

def merge_batches(queued: Batch, incoming: Batch) -> Batch:
    return Batch(
        workspace_id=incoming.workspace_id,
        items=list(dict.fromkeys([*queued.items, *incoming.items])),
    )

@Job.define("sync_workspace", concurrency_key=workspace_key, coalesce=merge_batches)
def SYNC_WORKSPACE(f: Builder, batch: Ref[Batch]) -> Ref[SyncResult]:
    return f.step(apply_batch, batch)

# Automatically serialized on workspace_key(batch) and coalesced via merge_batches:
run_id = await queue.enqueue(SYNC_WORKSPACE, Batch(workspace_id="ws-1", items=["doc-1"]))

# Per-call overrides:
# - coalesce=None creates a FIFO barrier (queued behind active work without coalescing)
# - concurrency_key=None opts out of keying for that call
barrier_id = await queue.enqueue(SYNC_WORKSPACE, Batch(workspace_id="ws-1", items=["doc-2"]), coalesce=None)
```

- **Declarative defaults with per-call overrides:** `@Job.define(..., concurrency_key=..., coalesce=...)` attaches the lane policy to the job itself so every `FlowQueue.enqueue(...)`, `f.call(...)`, and `f.try_call(...)` inherits it automatically. Pass `coalesce=None` to force a non-coalescing FIFO barrier, `concurrency_key=None` to run unkeyed, or an explicit key/policy to override the default.
- **Leading-edge execution:** when no run is active for `concurrency_key`, the first enqueued run starts immediately (`status="running"`).
- **Durable FIFO queue:** while an active run is `running` (including while parked in `f.sleep(...)` or retry backoff), subsequent enqueues for the same `concurrency_key` are persisted in `flow_runs` with `status="queued"` and no broker task yet. They are immediately visible to `runner.inspect(run_id)` and `Operations.list_runs(concurrency_key=..., status="queued")`.
- **Unified coalescing (`"keep_latest" | "keep_first" | Callable`):** `coalesce` accepts `"keep_latest"` (replace the trailing queued run's input), `"keep_first"` (keep the trailing queued run's input as-is), or a pure synchronous merge function `coalesce(queued_input, incoming_input) -> merged_input`. Incoming enqueues merge into the trailing `queued` coalescing run for the same `concurrency_key`, job version, and queue, increment `coalesced_count`, and return that queued run's ID. Active runs are never mutated, so at most one active run and one queued follower exist per coalesced key. When `run_id=` is also passed, it is only assigned if a new run is created; coalesced calls return the existing queued run's ID.
- **Automatic promotion & crash recovery:** when the active run reaches any terminal state (`succeeded`, `failed`, or `cancelled`), Spater atomically promotes the oldest `queued` run on that `concurrency_key` to `running` in the same database transaction and publishes its broker task. If a producer or worker crashes between database commit and broker publish, `FlowQueue`'s worker reconciliation loop republishes the pending delivery automatically.
- **Cancellation:** `queue.cancel(run_id)` on a `queued` run cancels it in place without disturbing the active run; cancelling the active run promotes and dispatches the next `queued` run for that key.
- **Keyed child calls (`f.call` / `f.try_call`) and deadlock protection:** a parent workflow calling a child job declared with `concurrency_key` inherits its lane automatically (or can specify a literal `str`, a `Ref[str]`, or a named sync function plus `coalesce` inline):

```python
@Job.define("sync_and_verify")
def SYNC_AND_VERIFY(f: Builder, batch: Ref[Batch]) -> Ref[Summary]:
    # Inherits SYNC_WORKSPACE's concurrency_key and coalesce automatically:
    result = f.call(SYNC_WORKSPACE, batch)
    return f.step(summarize, result)
```

  Under `FlowQueue`, if the target key is already busy (or the child is running asynchronously), the parent durably parks without holding a worker slot or polling; when the keyed child reaches a terminal state, Spater immediately wakes every waiting parent with the child's typed result (or `Succeeded` / `Failed` for `f.try_call`). Keyed `f.call` shares the exact same serialization lane and coalescing rules as external `FlowQueue.enqueue(...)` calls, and also works in-process under direct `Runner.run(...)`. If a keyed root run attempts to `f.call` / `f.try_call` a child on its own active `concurrency_key`, Spater fails the node immediately with a deadlock error instead of waiting forever.

### Middleware, error hooks, and custom `StepExecutor`

Both `Runner` and `FlowQueue` accept `executor=`, `middleware=`, and `on_error=`, and provide `@runner.middleware` / `@runner.on_error` (also on `queue`):

```python
from spater.flow import LocalExecutor, StepCall, StepExecutor, StepNext

@runner.middleware
async def log_steps(call: StepCall, call_next: StepNext):
    print(f"start {call.run_id}/{call.node_id} attempt={call.attempt} meta={dict(call.meta)}")
    return await call_next(call)

@runner.on_error
async def report_failure(call: StepCall, exc: BaseException) -> None:
    print(f"terminal failure in {call.run_id}/{call.node_id}: {exc}")
```

- **Middleware order:** first registered is outermost.
- **`on_error` timing:** called whenever a step attempt fails terminally (uncaught, non-retried, or retries exhausted).
- **Custom `StepExecutor`:** implement `async def execute(self, call: StepCall) -> Any` and `async def aclose(self) -> None` (delegating default cases to `LocalExecutor`) to route steps carrying `call.meta` to remote queues or specialized hardware while preserving DAG orchestration, retries, persistence, and recovery. `StepCall` exposes `job`, `run_id`, `node_id`, `attempt`, `fn`, `bound`, `env`, `allow_providers`, `deadline`, `meta`, `failure`, `.context`, and `.inputs()`.

---

## Durability, idempotency & lifecycle

- **Step-level persistence:** each node attempt is committed to `flow_node_runs` before downstream steps start. Once a run reaches a terminal state (`succeeded`, `failed`, or `cancelled`), full step payloads are cleared while truncated previews (`preview_bytes=16_384` default) remain for inspection.
- **Crash resumption:** on worker restart or redelivery, committed steps are skipped and interrupted steps are re-executed with their originally recorded `deadline` and the same `ctx.idempotency_key` (`f"{run_id}/{node_id}"`). Generation fencing ensures stale workers cannot overwrite a newer claim.
- **Idempotent starts:** pass a deterministic `run_id=` with `on_duplicate`:
  - `on_duplicate="fail"` (default): raises `RunExistsError` if `run_id` already exists.
  - `on_duplicate="use_existing"`: on `Runner.run`, returns the existing `Succeeded` or `Failed` result (raises `CancelledError` if cancelled, or `RunExistsError` if still running). On `FlowQueue.enqueue`, returns the existing `run_id`.
- **Inspection & control:**

```python
info = await runner.inspect(run_id)    # run record + "attempts" + "children"
graph = await runner.graph(run_id)     # saved Graph snapshot for that run's definition
await runner.cancel(run_id)            # cancel root run + descendants, fencing active workers
rerun = await runner.rerun(NIGHTLY, run_id)  # fresh run linked via rerun_of=run_id
```

---

## Visualizing graphs

Every `Job` and stored run can render its DAG as Mermaid or Graphviz DOT, with optional `current=` highlighting for a specific node:

```python
mermaid_src = NIGHTLY.graph().to_mermaid()
dot_src = NIGHTLY.graph().to_dot(current="transform")

# Or render the exact graph stored with a historical run:
saved = await runner.graph(run_id)
print(saved.to_mermaid())
```

- Browse rendered graphs for all sample jobs in [examples/flows/GRAPHS.md](../examples/flows/GRAPHS.md).
- Run the walkthrough in [examples/flow_quickstart.py](../examples/flow_quickstart.py) (see [examples/README.md](../examples/README.md)).
- For a local web UI showing runs, step attempts, saved graphs, and rerun diffs, see the [Workflow operations center](development.md#workflow-operations-center).

---

## Supported value types & validation errors

### Supported storable types

Values crossing job inputs, step outputs, and job outputs must be JSON-round-trippable and declared with one of:

- **Scalars:** `None`, `str`, `int`, finite `float`, `bool`, `uuid.UUID`, `datetime.datetime`, `datetime.date`
- **Structured records:** `@dataclass` (with storable field annotations), Pydantic v2 models (`BaseModel` / `RootModel`), `enum.Enum`, `enum.Flag`
- **Containers & refinements:** `list[T]`, `dict[K, V]`, `Mapping[K, V]`, `tuple[...]`, `set[T]`, `frozenset[T]`, `Sequence[T]`, `Literal[...]` (`str`, `int`, `bool`, `None`, or `Enum` members), `NewType`, and unions (`A | B`)

`Any`, unannotated parameters/returns, `*args`/`**kwargs`, and anonymous `lambda` step/provider functions are rejected at definition time.

### Common `FlowError` codes

| Code | Cause | Fix |
| --- | --- | --- |
| `missing-annotation` | Step, provider, or job builder parameter/return lacks a type hint | Add explicit annotations (job inputs/outputs must use `Ref[T]`). |
| `unsupported-type` | Used `Any` or an unsupported typing construct | Replace with concrete classes, unions, `list[T]`, `Literal`, or `NewType`. |
| `not-serializable` | Input or step return type cannot be stored as JSON | Return a dataclass, Pydantic model, Enum, scalar, or supported container. |
| `type-mismatch` | `Ref` type does not fit parameter or declared job return type | Match annotations or narrow a union first with `f.branch(...)`. |
| `missing-input` | Required parameter has neither a `Ref` arg nor a matching provider | Pass a `Ref` to `f.step(...)` or add a provider to `provides=[...]`. |
| `ambiguous-input` | Multiple providers in `provides=` match the same parameter type | Use distinct types or `NewType` wrappers for each provider. |
| `ref-out-of-scope` | Used a `Ref` from another job or a different branch arm | Keep `Ref`s within their defining scope or return them from the branch. |
| `duplicate-name` | Two nodes in the same job share a node ID | Pass a unique `name="..."` to one of the nodes. |
| `branch-missing-case` / `branch-extra-case` | `f.branch` cases do not match the subject union exactly | Cover every class in the union and remove unreachable cases. |
| `branch-overlap` | Two classes in a branch union have a subclass relationship | Branch on disjoint classes (no inheritance overlap). |
| `branch-return-mismatch` | Some surviving branch arms return a `Ref` while others return `None` | Return a `Ref` from every surviving arm, or `None` from all of them. |
| `map-items-not-list` / `map-item-mismatch` | `f.map` items is not `Ref[list[T]]` or `T` does not match child input | Ensure the upstream step returns `list[ChildInput]`. |
| `bad-provider` | Wrong provider signature (e.g., `PerWorker` with args, generator `PerStep`) | `PerWorker` takes 0 args; `PerStep` takes `(ctx: Context)` and returns directly. |
| `bad-retry` | `Retry.on` entry is neither an `Exception` nor in the step's return type | Only list exception classes or exact types from the step's return union. |
| `bad-duration` | `f.sleep` duration is non-positive, async, lambda, or uses a provider | Use a positive `timedelta` or a named sync pure function returning `timedelta`. |
| `never-succeeds` / `unreachable` | Every path ends in `fail`, or a node appears after `fail` | Ensure at least one path completes and remove nodes after `fail`. |

---

**Next:** [Getting Started](getting-started.md) · [Tasks & Workers](tasks-and-workers.md) · [Backends](backends.md) · [Operations](operations.md)
