"""Transactional flow records shared by direct runs and queued deliveries."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import sqlite3
import time
import weakref
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from threading import Lock
from typing import TYPE_CHECKING, Any, Literal, TypeVar
from uuid import NAMESPACE_URL, uuid5

from spater._core import _FlowStore, _FlowTransaction

from ._nodes import RunExistsError
from ._run_tasks import settle
from ._sqlite import SQLiteTransaction

if TYPE_CHECKING:
    from typing_extensions import LiteralString

Record = dict[str, Any]
Owner = tuple[str, int]
T = TypeVar("T")
_TERMINAL = frozenset(("succeeded", "failed", "cancelled"))
_IDENTITY = (
    "id",
    "job",
    "definition",
    "input",
    "root_id",
    "parent_id",
    "parent_node",
    "parent_attempt",
    "item_index",
    "rerun_of",
    "concurrency_key",
)
_ATTEMPT_KEY = ("run_id", "node_id", "attempt")
_PAYLOAD = ("output", "manifest")

# Keep JSON as text: typed values and the display order of preview keys must survive
# every round trip, including updates. Payloads can be released without rewriting previews.
_LIVE_ROOTS_INDEX = (
    "CREATE INDEX IF NOT EXISTS flow_live_roots ON flow_runs(id) WHERE id = root_id AND status = 'running'"
)
_SCHEMA: tuple[LiteralString, ...] = (
    """CREATE TABLE IF NOT EXISTS flow_definitions (
       digest text PRIMARY KEY, definition_json text NOT NULL, graph_json text)""",
    """CREATE TABLE IF NOT EXISTS flow_runs (
       id text PRIMARY KEY, root_id text NOT NULL REFERENCES flow_runs(id),
       definition text NOT NULL REFERENCES flow_definitions(digest), parent_id text REFERENCES flow_runs(id),
       parent_node text, parent_attempt integer, item_index integer,
       generation bigint NOT NULL DEFAULT 0, status text NOT NULL, record text NOT NULL,
       workflow_key text, started_at double precision, rerun_source text, concurrency_key text,
       UNIQUE(parent_id, parent_node, parent_attempt, item_index))""",
    "CREATE INDEX IF NOT EXISTS flow_runs_root_status ON flow_runs(root_id, status)",
    _LIVE_ROOTS_INDEX,
    """CREATE TABLE IF NOT EXISTS flow_node_runs (
       run_id text NOT NULL REFERENCES flow_runs(id), node_id text NOT NULL, attempt integer NOT NULL,
       record text NOT NULL, payload text, PRIMARY KEY(run_id, node_id, attempt))""",
    """CREATE TABLE IF NOT EXISTS flow_waiters (
       target_run_id text NOT NULL REFERENCES flow_runs(id),
       waiter_root_id text NOT NULL REFERENCES flow_runs(id),
       waiter_run_id text NOT NULL,
       waiter_node_id text NOT NULL,
       PRIMARY KEY(waiter_run_id, waiter_node_id))""",
)

_HISTORY_INDEXES: tuple[LiteralString, ...] = (
    "CREATE INDEX IF NOT EXISTS flow_runs_started ON flow_runs(started_at DESC, id DESC) WHERE id = root_id",
    "CREATE INDEX IF NOT EXISTS flow_workflow_started ON flow_runs(workflow_key, started_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS flow_runs_reruns ON flow_runs(rerun_source, started_at DESC) WHERE rerun_source <> 'null'",
    "CREATE INDEX IF NOT EXISTS flow_runs_lineage_unindexed ON flow_runs(id) WHERE rerun_source IS NULL OR workflow_key IS NULL",
    "CREATE INDEX IF NOT EXISTS flow_runs_unindexed ON flow_runs(id) WHERE workflow_key IS NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS flow_runs_active_key ON flow_runs(concurrency_key) WHERE id = root_id AND concurrency_key IS NOT NULL AND status IN ('running', 'cancelling')",
    "CREATE INDEX IF NOT EXISTS flow_runs_queued_key ON flow_runs(concurrency_key, started_at, id) WHERE id = root_id AND concurrency_key IS NOT NULL AND status = 'queued'",
    "CREATE INDEX IF NOT EXISTS flow_runs_concurrency_key_started ON flow_runs(concurrency_key, started_at DESC, id DESC) WHERE id = root_id AND concurrency_key IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS flow_waiters_target ON flow_waiters(target_run_id)",
    "CREATE INDEX IF NOT EXISTS flow_waiters_root ON flow_waiters(waiter_root_id)",
)


class ClaimLost(RuntimeError):
    """The current delivery can no longer change this run."""


class InputConflict(ValueError):
    """The same run and lineage exist with a different encoded input."""

    def __init__(self, run_id: str, prior_input: Any) -> None:
        super().__init__(f"run {run_id!r} already exists with different input")
        self.prior_input = prior_input


class DeadlockError(ValueError):
    """A keyed child call would create a circular wait on concurrency keys."""


@dataclass(frozen=True)
class PendingWake:
    """The previous delivery may publish its committed continuation again."""

    due: float | None = None
    waiting_on: tuple[str, ...] = ()


@dataclass(frozen=True)
class ObsoleteDelivery:
    """This broker task has no outstanding work for the run."""


@dataclass(frozen=True)
class DeliveryWatch:
    root_id: str
    generation: int
    expected: str
    previous: str | None
    queue: str | None
    pending_publish: bool = False
    concurrency_key: str | None = None
    waiting_on: tuple[str, ...] = ()
    due: float | None = None


def _watch(row: tuple[Any, ...]) -> DeliveryWatch | None:
    root_id, generation, record = row
    root = _read(record)
    delivery = root.get("delivery", {})
    if not delivery.get("expected"):
        return None
    raw_waiting = delivery.get("waiting_on")
    waiting_on = tuple(str(x) for x in raw_waiting) if isinstance(raw_waiting, list) else ()
    raw_due = delivery.get("due")
    due = float(raw_due) if isinstance(raw_due, (int, float)) else None
    return DeliveryWatch(
        root_id,
        generation,
        delivery["expected"],
        delivery.get("previous"),
        root.get("broker_queue"),
        bool(delivery.get("pending_publish", False)),
        root.get("concurrency_key"),
        waiting_on,
        due,
    )


class _DB:
    def __init__(self, tx: SQLiteTransaction | _FlowTransaction) -> None:
        self.tx = tx

    async def index_old_runs(self) -> None:
        # Only PostgreSQL can have records from older writers. Use the same
        # JSON encoding as new runs, including escaped NULs and ordered keys.
        if isinstance(self.tx, SQLiteTransaction):
            return
        while rows := await self.tx.unindexed():
            batch = []
            for run_id, text in rows:
                row = _read(text)
                batch.append((_dump(row["job"]), row["started_at"], _dump(row.get("rerun_of")), run_id))
            await self.tx.index(batch)

    async def root(self, owner: Owner, *, share: bool = False) -> str:
        """Lock the root before reading or modifying any record in its tree."""
        row = await self.tx.lock_root(owner[0], share, False)
        if row is None or row[0] != owner[1]:
            raise ClaimLost(f"claim {owner[1]} no longer owns root run {owner[0]!r}")
        return str(row[1])

    async def lock_key_for_root(self, root_id: str) -> str | None:
        """Acquire the per-key lock before any root row lock so lock order stays acyclic."""
        key = await self.tx.concurrency_key(root_id)
        if key is not None:
            await self.tx.lock_key(key)
        return key

    async def promote_next(self, key: str | None) -> Record | None:
        """Promote the oldest queued run for `key` if no active run remains."""
        if key is None or await self.tx.active_for_key(key) is not None:
            return None
        next_record = await self.tx.queued_for_key(key, False)
        if next_record is None:
            return None
        nxt = _read(next_record)
        delivery: dict[str, Any] = {"expected": nxt["id"], "pending_publish": True}
        if opts := nxt.get("delivery_options"):
            delivery.update(opts)
        nxt.pop("coalesce", None)
        nxt.update(status="running", delivery=delivery)
        await self.write_run(nxt)
        return nxt

    async def run(self, run_id: str) -> Record:
        record = await self.tx.run(run_id)
        if record is None:
            raise KeyError(run_id)
        return _read(record)

    async def write_run(self, run: Record, *, fence: bool = False) -> None:
        await self.tx.save(run["id"], run["status"], _dump(run), fence)

    async def attempts(self, run_id: str, payloads: bool = False) -> list[Record]:
        rows = await self.tx.attempts(run_id, payloads)
        return [_read(record) | (_read(payload) if payload is not None else {}) for record, payload in rows]

    async def terminalize(self, run: Record, *, fence: bool = False) -> None:
        """Release full values and close interrupted activations in the same commit."""
        await self.write_run(run, fence=fence)
        await self.tx.release(run["id"])
        if run["status"] == "succeeded":
            return
        for attempt in await self.attempts(run["id"]):
            if attempt["status"] in _TERMINAL or attempt["status"] in ("retried", "skipped"):
                continue
            failed = (
                run["status"] == "failed"
                and run.get("failure_kind") != "delivery"
                and run.get("node_id") == attempt["node_id"]
            )
            attempt["status"] = "failed" if failed else "cancelled"
            attempt["finished_at"] = run.get("finished_at")
            if failed:
                attempt["error"] = run.get("error")
            await self.tx.save_attempt((run["id"], attempt["node_id"], attempt["attempt"]), _dump(attempt), None)

    async def cancel_descendants(self, root_id: str, finished_at: float) -> None:
        for record in await self.tx.active(root_id):
            descendant = _read(record)
            descendant.update(status="cancelled", finished_at=finished_at)
            await self.terminalize(descendant)

    async def cancel_subtree(self, parent_id: str, finished_at: float) -> None:
        """Only cancel work below a failed isolated invocation, never its siblings."""
        parents = [parent_id]
        while parents:
            for record in await self.tx.children(parents.pop()):
                child = _read(record)
                if child["status"] in ("succeeded", "cancelled"):
                    continue
                parents.append(child["id"])
                if child["status"] not in _TERMINAL:
                    child.update(status="cancelled", finished_at=finished_at)
                    await self.terminalize(child)

    async def finish_failure(self, root: Record, finished_at: float) -> Record:
        failure = root.get("pending_failure")
        if failure is None:
            raise ValueError("root has no pending failure")
        current = await self.run(failure["run_id"])
        node_id, reason = failure["node_id"], failure["error"]
        while True:
            current.update(status="failed", finished_at=finished_at, node_id=node_id, error=reason)
            current.pop("pending_failure", None)
            await self.terminalize(current)
            if current["id"] == root["id"]:
                break
            reason = f"child {current['id']}, {node_id}: {reason}"
            node_id = current["parent_node"]
            current = await self.run(current["parent_id"])
        if root["id"] == root["root_id"]:
            await self.cancel_descendants(root["id"], finished_at)
        else:
            await self.cancel_subtree(root["id"], finished_at)
        return current


_DUMP_ENCODER = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"), allow_nan=False)
_SORTED_DUMP_ENCODER = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"), allow_nan=False, sort_keys=True)


def _dump(value: Any) -> str:
    return _DUMP_ENCODER.encode(value)


def _lineage(run: Record) -> str:
    return _SORTED_DUMP_ENCODER.encode([run.get(k) for k in _IDENTITY if k != "input"])


def _read(text: str) -> Record:
    data: Record = json.loads(text)
    return data


class _Memory:
    def __init__(self) -> None:
        self.offset = 0.0
        self.lock = Lock()
        self.waiters: dict[asyncio.Event, asyncio.AbstractEventLoop] = {}
        self.run_waiters: dict[str, dict[asyncio.Event, asyncio.AbstractEventLoop]] = {}
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        weakref.finalize(self, self.conn.close)
        self.conn.execute("PRAGMA foreign_keys = ON")
        for stmt in (*_SCHEMA, *_HISTORY_INDEXES):
            self.conn.execute(stmt)

    def notify_run(self, run_id: str) -> None:
        with self.lock:
            waiters = tuple(self.run_waiters.get(run_id, {}).items())
        for changed, loop in waiters:
            try:
                loop.call_soon_threadsafe(changed.set)
            except RuntimeError:
                if not loop.is_closed():
                    raise

    async def wait_until_terminal(self, run_id: str) -> Record:
        loop = asyncio.get_running_loop()
        while True:
            changed = asyncio.Event()
            with self.lock:
                row = self.conn.execute("SELECT record FROM flow_runs WHERE id=?", (run_id,)).fetchone()
                if row is None:
                    raise KeyError(run_id)
                rec = _read(row[0])
                if rec["status"] in _TERMINAL:
                    return rec
                self.run_waiters.setdefault(run_id, {})[changed] = loop
            try:
                await changed.wait()
            finally:
                with self.lock:
                    bucket = self.run_waiters.get(run_id)
                    if bucket is not None:
                        bucket.pop(changed, None)
                        if not bucket:
                            del self.run_waiters[run_id]

    def clock(self) -> float:
        with self.lock:
            return time.time() + self.offset

    def advance(self, seconds: float) -> None:
        with self.lock:
            self.offset += seconds
            waiters = tuple(self.waiters.items())
        for changed, loop in waiters:
            try:
                loop.call_soon_threadsafe(changed.set)
            except RuntimeError:
                if not loop.is_closed():
                    raise

    async def wait_until(self, due: float) -> None:
        loop = asyncio.get_running_loop()
        while True:
            changed = asyncio.Event()
            with self.lock:
                delay = due - (time.time() + self.offset)
                if delay <= 0:
                    return
                self.waiters[changed] = loop
            timer = loop.call_later(delay, changed.set)
            try:
                await changed.wait()
            finally:
                timer.cancel()
                with self.lock:
                    del self.waiters[changed]

    async def transact(self, fn: Callable[[_DB], Awaitable[T]]) -> T:
        # SQLiteTransaction methods complete inline, without yielding this lock.
        with self.lock, self.conn:
            return await fn(_DB(SQLiteTransaction(self.conn)))


_registry_lock = Lock()
_memory_stores: dict[str, _Memory] = {}


def _memory(url: str) -> _Memory:
    with _registry_lock:
        if url not in _memory_stores:
            _memory_stores[url] = _Memory()
        return _memory_stores[url]


def reset_memory(url: str | None) -> None:
    with _registry_lock:
        if url is None:
            _memory_stores.clear()
        else:
            _memory_stores.pop(url, None)


def advance_memory(url: str, seconds: float) -> None:
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds < 0:
        raise ValueError("seconds must be a finite non-negative number")
    _memory(url).advance(float(seconds))


def now(url: str) -> float:
    if url.startswith("memory://"):
        return _memory(url).clock()
    return time.time()


class RunStore:
    def __init__(self, url: str, *, pool_size: int = 4) -> None:
        self.url = url
        self._memory = _memory(url) if url.startswith("memory://") else None
        self._pool = None
        if self._memory is None:
            if type(pool_size) is not int or pool_size < 1:
                raise ValueError("pool_size must be a positive integer")
            self._pool = _FlowStore(url, pool_size, ";".join(_SCHEMA), ";".join(_HISTORY_INDEXES))
        self._known_defs: set[str] = set()

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()

    async def aclose(self) -> None:
        self.close()

    def clock(self) -> float:
        return self._memory.clock() if self._memory is not None else time.time()

    async def wait_until(self, due: float) -> None:
        if self._memory is None:
            await asyncio.sleep(max(0.0, due - self.clock()))
        else:
            await self._memory.wait_until(due)

    async def wait_until_terminal(self, run_id: str) -> Record:
        if self._memory is not None:
            return await self._memory.wait_until_terminal(run_id)
        delay = 0.02
        while True:
            row = await self.get(run_id)
            if row["status"] in _TERMINAL:
                return row
            await asyncio.sleep(delay)
            delay = min(delay * 2, 0.5)

    def _notify_terminal(self, run_id: str) -> None:
        if self._memory is not None:
            self._memory.notify_run(run_id)

    async def _postgres(self, fn: Callable[[_DB], Awaitable[T]]) -> T:
        assert self._pool is not None
        tx = await self._pool.begin()
        try:
            result = await fn(_DB(tx))
        except BaseException:
            await tx.finish(False)
            raise
        await tx.finish(True)
        return result

    async def _transaction(self, fn: Callable[[_DB], Awaitable[T]]) -> T:
        if self._memory is not None:
            return await self._memory.transact(fn)
        # A cancelled delivery must finish its transaction before another
        # generation can take over, even across repeated cancellation.
        return await settle(self._postgres(fn))

    async def create(
        self,
        run: Record,
        definition_json: str,
        *,
        owner: Owner | None = None,
        graph: Record | None = None,
        fail_if_exists: bool = False,
    ) -> bool:
        return await self._create_row(
            run, definition_json, owner=owner, graph=graph, fail_if_exists=fail_if_exists, generation=0
        )

    async def create_and_claim(
        self,
        run: Record,
        definition_json: str,
        *,
        graph: Record | None = None,
        fail_if_exists: bool = False,
    ) -> int:
        """Atomically insert a new root run and claim generation 1 in a single transaction."""
        created = await self._create_row(
            run, definition_json, owner=None, graph=graph, fail_if_exists=fail_if_exists, generation=1
        )
        return 1 if created else await self.claim(run["id"])

    async def _create_row(
        self,
        run: Record,
        definition_json: str,
        *,
        owner: Owner | None,
        graph: Record | None,
        fail_if_exists: bool,
        generation: int,
    ) -> bool:
        if run["definition"] != hashlib.sha256(definition_json.encode()).hexdigest():
            raise ValueError("run definition digest does not match its JSON")
        child = run.get("parent_id") is not None
        if child != (owner is not None) or (not child and run["id"] != run["root_id"]):
            raise ValueError("a root owns itself and a child requires its parent's claim")
        if child and any(run.get(key) is None for key in ("parent_node", "parent_attempt", "item_index")):
            raise ValueError("a mapped child requires its parent node, attempt and item index")
        digest = run["definition"]
        def_known = digest in self._known_defs

        async def create(db: _DB) -> bool:
            if owner is not None:
                if await db.root(owner, share=True) != "running" or run["root_id"] != owner[0]:
                    raise ClaimLost("cannot admit a child under an inactive or different root")
                parent = await db.run(run["parent_id"])
                if parent["root_id"] != owner[0] or parent["status"] != "running":
                    raise ClaimLost("parent is inactive or belongs to a different root")
            if not def_known:
                await db.tx.register(digest, definition_json, None if graph is None else _dump(graph))
            if await db.tx.insert_run(
                (run["id"], run["root_id"], digest),
                (run.get("parent_id"), run.get("parent_node"), run.get("parent_attempt"), run.get("item_index")),
                (generation, run["status"], _dump(run)),
                (_dump(run["job"]), run["started_at"], _dump(run.get("rerun_of")), run.get("concurrency_key")),
            ):
                return True
            if fail_if_exists:
                raise RunExistsError(f"run {run['id']!r} already exists")
            try:
                prior = await db.run(run["id"])
            except KeyError:
                raise ValueError("mapped item already belongs to a different child run") from None
            if _lineage(prior) != _lineage(run):
                raise ValueError(f"run {run['id']!r} already exists with different input, definition or lineage")
            if _SORTED_DUMP_ENCODER.encode(prior.get("input")) != _SORTED_DUMP_ENCODER.encode(run.get("input")):
                raise InputConflict(run["id"], prior.get("input"))
            return False

        created = await self._transaction(create)
        if not def_known and graph is not None:
            self._known_defs.add(digest)
        return created

    async def enqueue_keyed(
        self,
        run: Record,
        definition_json: str,
        *,
        graph: Record | None = None,
        on_duplicate: Literal["fail", "use_existing"] = "fail",
        coalesce: Callable[[Any], Any] | None = None,
    ) -> tuple[Record, bool]:
        """Atomically admit, queue, or coalesce a root run under its `concurrency_key`."""
        return await self._enqueue_keyed_impl(
            run,
            definition_json,
            graph=graph,
            on_duplicate=on_duplicate,
            coalesce=coalesce,
            waiter=None,
        )

    async def enqueue_keyed_for_waiter(
        self,
        run: Record,
        definition_json: str,
        *,
        graph: Record | None = None,
        owner: Owner,
        waiter_run_id: str,
        waiter_node_id: str,
        coalesce: Callable[[Any], Any] | None = None,
    ) -> tuple[Record, bool]:
        """Idempotently admit/queue/coalesce a keyed root run and register the caller as a durable waiter."""
        return await self._enqueue_keyed_impl(
            run,
            definition_json,
            graph=graph,
            on_duplicate="use_existing",
            coalesce=coalesce,
            waiter=(owner, waiter_run_id, waiter_node_id),
        )

    async def _enqueue_keyed_impl(
        self,
        run: Record,
        definition_json: str,
        *,
        graph: Record | None,
        on_duplicate: Literal["fail", "use_existing"],
        coalesce: Callable[[Any], Any] | None,
        waiter: tuple[Owner, str, str] | None,
    ) -> tuple[Record, bool]:
        if run["definition"] != hashlib.sha256(definition_json.encode()).hexdigest():
            raise ValueError("run definition digest does not match its JSON")
        if run.get("parent_id") is not None or run["id"] != run["root_id"]:
            raise ValueError("only root runs can use a concurrency_key")
        key = run.get("concurrency_key")
        if not isinstance(key, str) or not key.strip():
            raise ValueError("concurrency_key must be a non-empty string")
        digest = run["definition"]
        def_known = digest in self._known_defs
        registered = False

        def handle_duplicate(prior: Record) -> tuple[Record, bool]:
            if on_duplicate == "fail":
                raise RunExistsError(f"run {run['id']!r} already exists")
            if prior["id"] != prior["root_id"]:
                raise ValueError(f"run {run['id']!r} is a child run, not a root run")
            if prior["job"] != run["job"]:
                raise ValueError(f"run {run['id']!r} belongs to job {prior['job']!r}, not {run['job']!r}")
            if prior.get("concurrency_key") != key:
                raise ValueError(
                    f"run {run['id']!r} belongs to concurrency_key {prior.get('concurrency_key')!r}, not {key!r}"
                )
            needs_publish = prior["status"] == "running" and bool(prior.get("delivery", {}).get("pending_publish"))
            return prior, needs_publish

        async def record_waiter(db: _DB, target: Record) -> None:
            if waiter is not None and target["status"] not in _TERMINAL:
                waiter_owner, waiter_run_id, waiter_node_id = waiter
                await db.tx.add_waiter(target["id"], waiter_owner[0], waiter_run_id, waiter_node_id)

        async def enqueue(db: _DB) -> tuple[Record, bool]:
            nonlocal registered
            await db.tx.lock_key(key)
            if waiter is not None:
                waiter_owner, waiter_run_id, waiter_node_id = waiter
                if await db.root(waiter_owner, share=True) != "running":
                    raise ClaimLost("waiter root is closed to new work")
                if waiter_run_id != waiter_owner[0]:
                    wrun = await db.run(waiter_run_id)
                    if wrun["root_id"] != waiter_owner[0] or wrun["status"] != "running":
                        raise ClaimLost("waiter run is inactive or belongs to a different root")
                prior_target_id = await db.tx.waiter_target(waiter_run_id, waiter_node_id)
                if prior_target_id is not None:
                    prior_target = await db.run(prior_target_id)
                    needs_publish = prior_target["status"] == "running" and bool(
                        prior_target.get("delivery", {}).get("pending_publish")
                    )
                    return prior_target, needs_publish

            existing = await db.tx.run(run["id"])
            if existing is not None:
                prior, needs_publish = handle_duplicate(_read(existing))
                await record_waiter(db, prior)
                return prior, needs_publish

            active_json = await db.tx.active_for_key(key)
            if active_json is None:
                if not def_known:
                    await db.tx.register(digest, definition_json, None if graph is None else _dump(graph))
                    registered = True
                delivery: dict[str, Any] = {"expected": run["id"], "pending_publish": True}
                if opts := run.get("delivery_options"):
                    delivery.update(opts)
                record: Record = {**run, "status": "running", "delivery": delivery}
                if not await db.tx.insert_run(
                    (record["id"], record["root_id"], digest),
                    (None, None, None, None),
                    (0, "running", _dump(record)),
                    (_dump(record["job"]), record["started_at"], _dump(record.get("rerun_of")), key),
                ):
                    prior, needs_publish = handle_duplicate(await db.run(run["id"]))
                    await record_waiter(db, prior)
                    return prior, needs_publish
                await record_waiter(db, record)
                return record, True

            active = _read(active_json)
            if waiter is not None:
                waiter_root_id = waiter[0][0]
                stack = [str(active["id"])]
                visited: set[str] = set()
                while stack:
                    cur_id = stack.pop()
                    if cur_id == waiter_root_id:
                        raise DeadlockError(
                            f"deadlock: run {waiter_root_id!r} cannot await a child on concurrency_key {key!r}"
                        )
                    if cur_id in visited:
                        continue
                    visited.add(cur_id)
                    try:
                        cur = await db.run(cur_id)
                    except KeyError:
                        continue
                    cur_waiting = cur.get("delivery", {}).get("waiting_on")
                    if isinstance(cur_waiting, list):
                        for dep in cur_waiting:
                            dep_id = str(dep)
                            stack.append(dep_id)
                            try:
                                dep_row = await db.run(dep_id)
                            except KeyError:
                                continue
                            dep_key = dep_row.get("concurrency_key")
                            if dep_key is not None and dep_row["status"] == "queued":
                                dep_active = await db.tx.active_for_key(dep_key)
                                if dep_active is not None:
                                    stack.append(str(_read(dep_active)["id"]))

            tail_json = await db.tx.queued_for_key(key, True)
            tail = _read(tail_json) if tail_json is not None else None
            if (
                coalesce is not None
                and tail is not None
                and tail.get("coalesce") is True
                and tail["job"] == run["job"]
                and tail["definition"] == digest
                and tail.get("broker_queue") == run.get("broker_queue")
            ):
                tail["input"] = coalesce(tail["input"])
                tail["coalesced_count"] = int(tail.get("coalesced_count", 0)) + 1
                await db.write_run(tail)
                await record_waiter(db, tail)
                return tail, False

            if not def_known:
                await db.tx.register(digest, definition_json, None if graph is None else _dump(graph))
                registered = True
            # Keep per-key FIFO timestamps strictly monotonic even on the same clock tick.
            floor = float(tail["started_at"] if tail is not None else active["started_at"])
            started_at = float(run["started_at"])
            if started_at <= floor:
                started_at = math.nextafter(floor, math.inf)
            queued_record: Record = {**run, "status": "queued", "started_at": started_at}
            queued_record.pop("delivery", None)
            if coalesce is not None:
                queued_record["coalesce"] = True
            if not await db.tx.insert_run(
                (queued_record["id"], queued_record["root_id"], digest),
                (None, None, None, None),
                (0, "queued", _dump(queued_record)),
                (_dump(queued_record["job"]), started_at, _dump(queued_record.get("rerun_of")), key),
            ):
                prior, needs_publish = handle_duplicate(await db.run(run["id"]))
                await record_waiter(db, prior)
                return prior, needs_publish
            await record_waiter(db, queued_record)
            return queued_record, False

        record, needs_publish = await self._transaction(enqueue)
        if registered and graph is not None:
            self._known_defs.add(digest)
        return record, needs_publish

    async def clear_waiter(self, waiter_run_id: str, waiter_node_id: str) -> None:
        await self._transaction(lambda db: db.tx.remove_waiter(waiter_run_id, waiter_node_id))

    async def waiters_for_target(self, target_run_id: str) -> list[str]:
        return await self._transaction(lambda db: db.tx.waiters_for_target(target_run_id))

    async def wake_waiter(self, waiter_root_id: str, completed_target_id: str) -> Record | None:
        """Transition a parked waiter whose target completed into `pending_publish` for immediate wakeup."""

        async def wake(db: _DB) -> Record | None:
            target = await db.run(completed_target_id)
            if target["status"] not in _TERMINAL:
                return None
            row = await db.tx.lock_root(waiter_root_id, False, True)
            if row is None:
                return None
            root = _read(row[1])
            if root["status"] != "running":
                return None
            delivery = root.get("delivery", {})
            waiting_on = delivery.get("waiting_on")
            if not isinstance(waiting_on, list) or completed_target_id not in waiting_on:
                return None
            expected = delivery.get("expected")
            if not expected:
                return None
            if delivery.get("due") is not None:
                # A future timer task already exists under `expected`; allocate a fresh immediate token.
                expected = str(uuid5(NAMESPACE_URL, f"spater.flow/wake/{expected}/{completed_target_id}"))
            root["delivery"] = {
                "expected": expected,
                "pending_publish": True,
            }
            await db.write_run(root)
            return root

        return await self._transaction(wake)

    async def active_for_key(self, concurrency_key: str) -> Record | None:
        async def load(db: _DB) -> Record | None:
            record = await db.tx.active_for_key(concurrency_key)
            return None if record is None else _read(record)

        return await self._transaction(load)

    async def get(self, run_id: str) -> Record:
        return await self._transaction(lambda db: db.run(run_id))

    async def cancel(self, run_id: str) -> Record:
        """Atomically cancel a root run, fencing any active worker."""
        record, _ = await self.cancel_with_tokens(run_id)
        return record

    async def cancel_with_tokens(self, run_id: str) -> tuple[Record, tuple[str, ...]]:
        """Atomically cancel a root run and return any delivery tokens that were active prior to cancel."""
        finished = self.clock()

        class _RetryWithKey(Exception):
            def __init__(self, key: str | None) -> None:
                self.key = key

        expected_key: str | None = None
        use_hint = False

        async def cancel_tx(db: _DB) -> tuple[Record, tuple[str, ...]]:
            if use_hint:
                key = expected_key
                if key is not None:
                    await db.tx.lock_key(key)
            else:
                key = await db.lock_key_for_root(run_id)
            row = await db.tx.lock_root(run_id, False, True)
            if row is None:
                try:
                    existing = await db.run(run_id)
                except KeyError:
                    raise KeyError(run_id) from None
                raise ValueError(f"cancel the root run {existing['root_id']!r} instead of mapped child {run_id!r}")
            root = _read(row[1])
            actual_key = root.get("concurrency_key")
            if actual_key != key:
                raise _RetryWithKey(actual_key)
            delivery = root.get("delivery", {})
            tokens = tuple(
                dict.fromkeys(
                    str(tok)
                    for tok in (delivery.get("expected"), delivery.get("previous"))
                    if isinstance(tok, str) and tok
                )
            )
            if root["status"] in _TERMINAL:
                return root, tokens
            if root.get("pending_failure"):
                await db.write_run(root, fence=True)
                failed = await db.finish_failure(root, finished)
                await db.tx.remove_waiters_for_root(run_id)
                await db.promote_next(actual_key)
                return failed, tokens
            if "delivery" in root:
                root["delivery"] = {"expected": None}
            root.update(status="cancelled", finished_at=finished)
            await db.terminalize(root, fence=True)
            await db.cancel_descendants(run_id, finished)
            await db.tx.remove_waiters_for_root(run_id)
            await db.promote_next(actual_key)
            return root, tokens

        while True:
            try:
                res, tokens = await self._transaction(cancel_tx)
                break
            except _RetryWithKey as retry:
                expected_key = retry.key
                use_hint = True
        self._notify_terminal(run_id)
        return res, tokens

    async def run_page(
        self,
        *,
        offset: int,
        limit: int,
        q: str = "",
        status: str | None = None,
        workflow: str | None = None,
        concurrency_key: str | None = None,
        since: float | None = None,
        until: float | None = None,
        parent: str | None = None,
        rerun_of: str | None = None,
        node: str | None = None,
    ) -> tuple[list[Record], int]:
        async def page(db: _DB) -> tuple[list[Record], int]:
            await db.index_old_runs()
            needle = None
            if q:
                needle = "%" + _dump(q.lower())[1:-1].replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%"
            rows, total = await db.tx.page(
                (offset, limit),
                (
                    parent,
                    status,
                    _dump(rerun_of) if rerun_of is not None else None,
                    node,
                    _dump(workflow) if workflow is not None else None,
                    concurrency_key,
                ),
                (q if q and "\x00" not in q else None, needle),
                (since, until),
            )
            return [_read(record) for record in rows], total

        return await self._transaction(page)

    async def latest_runs(self, workflow: str | None = None) -> list[Record]:
        async def load(db: _DB) -> list[Record]:
            await db.index_old_runs()
            rows = await db.tx.latest(None if workflow is None else _dump(workflow))
            return [_read(record) for record in rows]

        return await self._transaction(load)

    async def definition(self, digest: str) -> str:
        value = await self._transaction(lambda db: db.tx.definition(digest, False))
        if value is None:
            raise KeyError(digest)
        return value

    async def graph(self, digest: str) -> Record:
        value = await self._transaction(lambda db: db.tx.definition(digest, True))
        if value is None:
            raise KeyError(digest)
        return _read(value)

    async def claim(self, root_id: str) -> int:
        async def claim(db: _DB) -> int:
            row = await db.tx.lock_root(root_id, False, True)
            if row is None:
                raise KeyError(root_id)
            generation, record = row
            root = _read(record)
            if root["status"] == "queued":
                raise ValueError(f"cannot claim queued run {root_id!r} before it is promoted")
            if "delivery" in root:
                root["delivery"] = {"expected": None}
            await db.write_run(root, fence=True)
            return int(generation) + 1

        return await self._transaction(claim)

    async def claim_delivery(self, root_id: str, task_id: str) -> int | PendingWake | ObsoleteDelivery:
        """Fence broker claims by the expected delivery token, including genuine redeliveries."""

        async def claim(db: _DB) -> int | PendingWake | ObsoleteDelivery:
            row = await db.tx.lock_root(root_id, False, True)
            if row is None:
                raise KeyError(root_id)
            generation, record = row
            root = _read(record)
            if root["status"] in _TERMINAL or root["status"] == "queued":
                return ObsoleteDelivery()
            delivery = root.get("delivery", {})
            if task_id != delivery.get("expected", root_id):
                if task_id == delivery.get("previous"):
                    raw_waiting = delivery.get("waiting_on")
                    waiting = tuple(str(x) for x in raw_waiting) if isinstance(raw_waiting, list) else ()
                    return PendingWake(delivery.get("due"), waiting)
                return ObsoleteDelivery()
            root["delivery"] = {"expected": task_id}
            await db.write_run(root, fence=True)
            return int(generation) + 1

        return await self._transaction(claim)

    async def park_delivery(
        self,
        root_id: str,
        task_id: str,
        next_id: str,
        due: float | None,
        owner: Owner,
        *,
        waiting_on: Sequence[str] = (),
    ) -> bool:
        """Commit a continuation before publishing it. Returns `True` when a waited target is already terminal."""
        if next_id == task_id:
            raise ValueError("continuation must have a new task ID")

        async def park(db: _DB) -> bool:
            if owner[0] != root_id or await db.root(owner) != "running":
                raise ClaimLost("run is inactive or belongs to a different root")
            root = await db.run(root_id)
            if root.get("delivery", {}).get("expected", root_id) != task_id:
                raise ClaimLost("another delivery owns this run")
            if waiting_on:
                for target_id in waiting_on:
                    target = await db.run(target_id)
                    if target["status"] in _TERMINAL:
                        root["delivery"] = {
                            "expected": next_id,
                            "previous": task_id,
                            "pending_publish": True,
                        }
                        await db.write_run(root)
                        return True
            new_delivery: dict[str, Any] = {"expected": next_id, "previous": task_id}
            if due is not None:
                new_delivery["due"] = due
            if waiting_on:
                new_delivery["waiting_on"] = list(waiting_on)
            root["delivery"] = new_delivery
            await db.write_run(root)
            return False

        return await self._transaction(park)

    async def delivery_watches(self, after: str) -> tuple[str, list[DeliveryWatch]]:
        async def page(db: _DB) -> tuple[str, list[DeliveryWatch]]:
            rows = await db.tx.watches(after)
            return (rows[-1][0] if len(rows) == 64 else ""), [watch for row in rows if (watch := _watch(row))]

        return await self._transaction(page)

    async def delivery_watch(self, root_id: str) -> DeliveryWatch | None:
        async def load(db: _DB) -> DeliveryWatch | None:
            row = await db.tx.watch(root_id, False)
            return _watch(row) if row else None

        return await self._transaction(load)

    async def fail_delivery(self, watch: DeliveryWatch, error: str) -> None:
        finished = self.clock()

        async def fail(db: _DB) -> None:
            key = await db.lock_key_for_root(watch.root_id)
            row = await db.tx.watch(watch.root_id, True)
            if row is None or _watch(row) != watch:
                return
            root = _read(row[2])
            if root.get("pending_failure"):
                await db.finish_failure(root, finished)
            else:
                root.update(
                    status="failed", finished_at=finished, node_id="$delivery", failure_kind="delivery", error=error
                )
                await db.terminalize(root)
                await db.cancel_descendants(watch.root_id, finished)
            await db.tx.remove_waiters_for_root(watch.root_id)
            await db.promote_next(key)

        await self._transaction(fail)
        self._notify_terminal(watch.root_id)

    async def update(self, run_id: str, fields: Record, owner: Owner) -> None:
        if any(key in fields for key in _IDENTITY):
            raise ValueError("cannot update run identity fields")
        is_child = run_id != owner[0]
        terminal_root = not is_child and fields.get("status") in _TERMINAL

        async def update(db: _DB) -> None:
            key = await db.lock_key_for_root(run_id) if terminal_root else None
            root_status = await db.root(owner, share=is_child)
            run = await db.run(run_id)
            if run["root_id"] != owner[0]:
                raise ClaimLost("run belongs to a different root")
            if run["status"] in _TERMINAL and all(run.get(k) == v for k, v in fields.items()):
                return
            if root_status in _TERMINAL or run["status"] in _TERMINAL:
                raise ClaimLost("run is already terminal")
            status = fields.get("status", run["status"])
            if root_status == "cancelling" and status not in ("cancelling", "cancelled"):
                raise ClaimLost("root cancellation has begun")
            if not is_child and run.get("pending_failure") is not None:
                if status == "failed":
                    await db.finish_failure(run, fields["finished_at"])
                    await db.tx.remove_waiters_for_root(run_id)
                    await db.promote_next(key)
                    return
                if status in ("cancelling", "cancelled"):
                    return
                if status == "succeeded":
                    raise ClaimLost("root already has a committed failure")
            run.update(fields)
            if status not in _TERMINAL:
                await db.write_run(run)
                return
            await db.terminalize(run)
            if not is_child and status in ("failed", "cancelled"):
                await db.cancel_descendants(run_id, run["finished_at"])
            if not is_child:
                await db.tx.remove_waiters_for_root(run_id)
                await db.promote_next(key)

        await self._transaction(update)
        if terminal_root:
            self._notify_terminal(run_id)

    async def finish_failure(self, root_id: str, owner: Owner, finished_at: float) -> Record:
        is_root = root_id == owner[0]

        async def finish(db: _DB) -> Record:
            key = await db.lock_key_for_root(root_id) if is_root else None
            status = await db.root(owner)
            root = await db.run(root_id)
            if root["root_id"] != owner[0]:
                raise ClaimLost("run belongs to a different root")
            if root_id != owner[0] and status != "running":
                raise ClaimLost("root is closed to new work")
            if root["status"] == "failed":
                return root
            if root["status"] in ("succeeded", "cancelled"):
                raise ClaimLost("run is already terminal")
            result = await db.finish_failure(root, finished_at)
            if is_root:
                await db.tx.remove_waiters_for_root(root_id)
                await db.promote_next(key)
            return result

        res = await self._transaction(finish)
        if is_root:
            self._notify_terminal(root_id)
        return res

    async def attempt(self, run_id: str, node_id: str, attempt: int) -> Record | None:
        async def get(db: _DB) -> Record | None:
            row = await db.tx.attempt((run_id, node_id, attempt))
            if row is None:
                return None
            return _read(row[0]) | (_read(row[1]) if row[1] is not None else {})

        return await self._transaction(get)

    async def put_attempt(
        self, run_id: str, node_id: str, attempt: int, fields: Record, owner: Owner, *, failure_root: str | None = None
    ) -> None:
        if any(key in fields for key in _ATTEMPT_KEY):
            raise ValueError("cannot update attempt identity fields")
        is_failure = fields.get("status") == "failed"

        async def put(db: _DB) -> None:
            if await db.root(owner, share=not is_failure) != "running":
                raise ClaimLost("root is closed to new work")
            run: Record | None = None
            if run_id != owner[0]:
                run = await db.run(run_id)
                if run["root_id"] != owner[0] or run["status"] != "running":
                    raise ClaimLost("run is inactive or belongs to a different root")
            key = run_id, node_id, attempt
            row = await db.tx.attempt(key)
            record = dict(zip(_ATTEMPT_KEY, key)) if row is None else _read(row[0])
            payload = {} if row is None or row[1] is None else _read(row[1])
            for name, value in fields.items():
                (payload if name in _PAYLOAD else record)[name] = value
            await db.tx.save_attempt(key, _dump(record), _dump(payload) if payload else None)
            if fields.get("status") in ("succeeded", "failed"):
                await db.tx.remove_waiter(run_id, node_id)

            if is_failure:
                root = await db.run(owner[0] if failure_root is None else failure_root)
                if root["root_id"] != owner[0] or root["status"] != "running":
                    raise ClaimLost("failure boundary is inactive or belongs to a different root")
                if root.get("pending_failure") is None:
                    root["pending_failure"] = {"run_id": run_id, "node_id": node_id, "error": fields["error"]}
                    await db.write_run(root)

        await self._transaction(put)

    async def attempts(self, run_id: str) -> list[Record]:
        return await self._transaction(lambda db: db.attempts(run_id))

    async def attempts_with_payload(self, run_id: str) -> list[Record]:
        return await self._transaction(lambda db: db.attempts(run_id, True))

    async def children(self, run_id: str) -> list[Record]:
        return [_read(row) for row in await self._transaction(lambda db: db.tx.children(run_id))]


def open_store(url: str, *, pool_size: int = 4) -> RunStore:
    if not url.startswith(("memory://", "postgres://", "postgresql://")):
        raise ValueError("flow runs require a memory:// or Postgres broker URL")
    return RunStore(url, pool_size=pool_size)
