"""SQLite adapter for the in-memory workflow store.

These methods have the same awaitable interface as the native PostgreSQL
transaction. They never suspend, so the in-memory transaction remains atomic
under the store's cross-thread lock.
"""

from __future__ import annotations

import sqlite3
from typing import Any


class SQLiteTransaction:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    async def definition(self, digest: str, graph: bool) -> str | None:
        row = self.conn.execute(
            "SELECT definition_json, graph_json FROM flow_definitions WHERE digest = ?", (digest,)
        ).fetchone()
        return row[int(graph)] if row else None

    async def register(self, digest: str, definition: str, graph: str | None) -> None:
        self.conn.execute(
            """INSERT INTO flow_definitions (digest, definition_json, graph_json) VALUES (?, ?, ?)
            ON CONFLICT (digest) DO UPDATE SET graph_json=excluded.graph_json
            WHERE flow_definitions.graph_json IS NULL AND excluded.graph_json IS NOT NULL""",
            (digest, definition, graph),
        )

    async def insert_run(
        self,
        ids: tuple[str, str, str],
        parent: tuple[str | None, str | None, int | None, int | None],
        state: tuple[int, str, str],
        history: tuple[str, float, str, str | None],
    ) -> bool:
        return bool(
            self.conn.execute(
                """INSERT INTO flow_runs
               (id,root_id,definition,parent_id,parent_node,parent_attempt,item_index,generation,status,record,workflow_key,started_at,rerun_source,concurrency_key)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
                (*ids, *parent, *state, *history),
            ).rowcount
        )

    async def concurrency_key(self, id: str) -> str | None:
        row = self.conn.execute("SELECT concurrency_key FROM flow_runs WHERE id=? AND id=root_id", (id,)).fetchone()
        return row[0] if row else None

    async def lock_key(self, key: str) -> None:
        return None

    async def active_for_key(self, key: str) -> str | None:
        row = self.conn.execute(
            """SELECT record FROM flow_runs
               WHERE id=root_id AND concurrency_key=? AND status IN ('running','cancelling')
               LIMIT 1""",
            (key,),
        ).fetchone()
        return row[0] if row else None

    async def queued_for_key(self, key: str, newest: bool) -> str | None:
        order = "started_at DESC, id DESC" if newest else "started_at ASC, id ASC"
        row = self.conn.execute(
            f"""SELECT record FROM flow_runs
                WHERE id=root_id AND concurrency_key=? AND status='queued'
                ORDER BY {order} LIMIT 1""",
            (key,),
        ).fetchone()
        return row[0] if row else None

    async def waiter_target(self, waiter_run_id: str, waiter_node_id: str) -> str | None:
        row = self.conn.execute(
            "SELECT target_run_id FROM flow_waiters WHERE waiter_run_id=? AND waiter_node_id=?",
            (waiter_run_id, waiter_node_id),
        ).fetchone()
        return row[0] if row else None

    async def add_waiter(
        self, target_run_id: str, waiter_root_id: str, waiter_run_id: str, waiter_node_id: str
    ) -> None:
        self.conn.execute(
            """INSERT INTO flow_waiters (target_run_id, waiter_root_id, waiter_run_id, waiter_node_id)
               VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING""",
            (target_run_id, waiter_root_id, waiter_run_id, waiter_node_id),
        )

    async def remove_waiter(self, waiter_run_id: str, waiter_node_id: str) -> None:
        self.conn.execute(
            "DELETE FROM flow_waiters WHERE waiter_run_id=? AND waiter_node_id=?",
            (waiter_run_id, waiter_node_id),
        )

    async def remove_waiters_for_root(self, waiter_root_id: str) -> None:
        self.conn.execute("DELETE FROM flow_waiters WHERE waiter_root_id=?", (waiter_root_id,))

    async def waiters_for_target(self, target_run_id: str) -> list[str]:
        return [
            r[0]
            for r in self.conn.execute(
                "SELECT DISTINCT waiter_root_id FROM flow_waiters WHERE target_run_id=? ORDER BY waiter_root_id",
                (target_run_id,),
            )
        ]

    async def lock_root(self, id: str, share: bool, record: bool) -> tuple[int, str] | None:
        row = self.conn.execute(
            "SELECT generation,status,record FROM flow_runs WHERE id=? AND root_id=id", (id,)
        ).fetchone()
        return (row[0], row[2 if record else 1]) if row else None

    async def run(self, id: str) -> str | None:
        row = self.conn.execute("SELECT record FROM flow_runs WHERE id=?", (id,)).fetchone()
        return row[0] if row else None

    async def save(self, id: str, status: str, record: str, fence: bool) -> None:
        self.conn.execute(
            "UPDATE flow_runs SET status=?,record=?,generation=generation+? WHERE id=?",
            (status, record, int(fence), id),
        )

    async def children(self, id: str) -> list[str]:
        return [
            r[0]
            for r in self.conn.execute(
                "SELECT record FROM flow_runs WHERE parent_id=? ORDER BY parent_node,parent_attempt,item_index", (id,)
            )
        ]

    async def active(self, id: str) -> list[str]:
        return [
            r[0]
            for r in self.conn.execute(
                "SELECT record FROM flow_runs WHERE root_id=? AND status NOT IN ('succeeded','failed','cancelled')",
                (id,),
            )
        ]

    async def watches(self, after: str) -> list[tuple[str, int, str]]:
        return self.conn.execute(
            "SELECT id,generation,record FROM flow_runs WHERE id=root_id AND status='running' AND id>? ORDER BY id LIMIT 64",
            (after,),
        ).fetchall()

    async def watch(self, id: str, lock: bool) -> tuple[str, int, str] | None:
        row = self.conn.execute(
            "SELECT id,generation,record FROM flow_runs WHERE id=? AND id=root_id AND status='running'", (id,)
        ).fetchone()
        return (row[0], row[1], row[2]) if row else None

    async def attempt(self, key: tuple[str, str, int]) -> tuple[str, str | None] | None:
        row = self.conn.execute(
            "SELECT record,payload FROM flow_node_runs WHERE run_id=? AND node_id=? AND attempt=?", key
        ).fetchone()
        return (row[0], row[1]) if row else None

    async def attempts(self, id: str, payloads: bool) -> list[tuple[str, str | None]]:
        sql = (
            "SELECT record,payload FROM flow_node_runs WHERE run_id=? ORDER BY node_id,attempt"
            if payloads
            else "SELECT record,NULL FROM flow_node_runs WHERE run_id=? ORDER BY node_id,attempt"
        )
        return self.conn.execute(sql, (id,)).fetchall()

    async def save_attempt(self, key: tuple[str, str, int], record: str, payload: str | None) -> None:
        self.conn.execute(
            """INSERT INTO flow_node_runs (run_id,node_id,attempt,record,payload) VALUES (?,?,?,?,?)
            ON CONFLICT (run_id,node_id,attempt) DO UPDATE SET record=excluded.record,payload=excluded.payload""",
            (*key, record, payload),
        )

    async def release(self, id: str) -> None:
        self.conn.execute("UPDATE flow_node_runs SET payload=NULL WHERE run_id=? AND payload IS NOT NULL", (id,))

    async def latest(self, workflow: str | None) -> list[str]:
        if workflow is not None:
            rows = self.conn.execute(
                "SELECT record FROM flow_runs WHERE workflow_key=? ORDER BY started_at DESC,id DESC LIMIT 1",
                (workflow,),
            )
        else:
            rows = self.conn.execute("""SELECT record FROM flow_runs WHERE id IN (
                SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY workflow_key
                ORDER BY started_at DESC,id DESC) AS position FROM flow_runs) ranked WHERE position=1)""")
        return [r[0] for r in rows]

    async def page(
        self,
        bounds: tuple[int, int],
        filters: tuple[str | None, str | None, str | None, str | None, str | None, str | None],
        search: tuple[str | None, str | None],
        dates: tuple[float | None, float | None],
    ) -> tuple[list[str], int]:
        offset, limit = bounds
        parent, status, rerun, node, workflow, concurrency_key = filters
        exact, pattern = search
        since, until = dates
        where: list[str] = []
        args: list[Any] = []
        if parent is not None:
            where.append("parent_id = ?")
            args.append(parent)
            order = "parent_node, parent_attempt, item_index, id"
        else:
            where.append("(id = root_id OR id = ?)")
            args.append(exact)
            order = "started_at DESC, id DESC"
        for condition, value in (
            ("status = ?", status),
            ("rerun_source <> 'null' AND rerun_source = ?", rerun),
            ("parent_node = ?", node),
            ("workflow_key = ?", workflow),
            ("started_at >= ?", since),
            ("started_at <= ?", until),
            ("concurrency_key = ?", concurrency_key),
        ):
            if value is not None:
                where.append(condition)
                args.append(value)
        if pattern is not None:
            where.append("(lower(id) LIKE ? ESCAPE '!' OR lower(workflow_key) LIKE ? ESCAPE '!')")
            args.extend((pattern, pattern))
        clause = " FROM flow_runs WHERE " + " AND ".join(where)
        count = self.conn.execute("SELECT count(*)" + clause, args).fetchone()
        rows = self.conn.execute(
            "SELECT record" + clause + " ORDER BY " + order + " LIMIT ? OFFSET ?", (*args, limit, offset)
        )
        return [r[0] for r in rows], int(count[0])
