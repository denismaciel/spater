# Spater Examples

Every runnable example below works out of the box with **zero external services** (using the in-process `memory://` broker or printing SQL directly). Pass `--url` / `--dsn` where supported to run the same code against Redis or Postgres.

## Runnable Scripts

| Example | What it demonstrates | Run command |
| --- | --- | --- |
| [`quickstart.py`](./quickstart.py) | Typed dataclass payloads & results, async + sync tasks, `process_in` scheduling with `advance_time`, explicit `Retry(..., after=...)`, and `drain(app)` (supports `--url redis://...` / `postgres://...`). | `uv run --no-sync python examples/quickstart.py` |
| [`patterns.py`](./patterns.py) | Production task-queue patterns: `@app.lifespan`, `@app.middleware`, `@app.on_error`, `@app.group_aggregator`, `Semaphore` rate limiting (`RateLimited` retries without failures), and cooperative cancellation via `TaskContext`. | `uv run --no-sync python examples/patterns.py` |
| [`postgres_outbox.py`](./postgres_outbox.py) | Postgres transactional outbox: `schema_sql()`, `enqueue_statement(...)` for both `paramstyle="format"` (`psycopg`) and `paramstyle="numeric"` (`asyncpg`), transaction snippets, and optional live `--dsn` execution. | `uv run --no-sync python examples/postgres_outbox.py` |
| [`flow_quickstart.py`](./flow_quickstart.py) | Self-contained `spater.flow` DAG: plain business functions, parallel steps, exhaustive `f.branch(...)`, `f.map(...)`, `Retry(...)`, graph rendering (ASCII + Mermaid), `Runner("memory://...")`, `runner.inspect(...)`, and `runner.rerun(...)`. | `uv run --no-sync python examples/flow_quickstart.py` |

## `spater.flow` Reference Catalog (`examples/flows/`)

A larger multi-module reference catalog showing plain domain modules wired into typed DAGs:

| File | Description | Command |
| --- | --- | --- |
| [`flows/jobs.py`](./flows/jobs.py) | Seven real-world DAG definitions (`nightly_report`, `loss_runs`, `carrier_quote`, `submission`, `onboard`, `triage`, `archived_report`) using `PerWorker`, `PerStep`, `sleep`, `branch`, `map`, `retry`, and `catch`. | Imported by `flows.draw` and the test suite |
| [`flows/GRAPHS.md`](./flows/GRAPHS.md) | Rendered Mermaid diagrams for every job in `flows/jobs.py`, including a parked-node highlight example. | View directly in Markdown / GitHub |
| [`flows/draw.py`](./flows/draw.py) | Renders `job.graph().to_mermaid()` for every job in `flows/jobs.py` to regenerate `GRAPHS.md`. | `PYTHONPATH=examples uv run --no-sync python -m flows.draw` |
