from __future__ import annotations

from typing import TYPE_CHECKING

from spater import _core

if TYPE_CHECKING:
    from typing_extensions import Unpack

    from spater.options import RawEnqueueOptions


class Client(_core.Client):
    """Enqueues tasks into Redis, Postgres, or an in-memory broker.

    Accepts ``redis://`` (wire-compatible with Go's asynq), ``postgresql://``
    / ``postgres://``, or ``memory://<name>`` URLs. Blocking methods
    (``enqueue``, ``ping``) release the GIL while waiting on I/O, so one
    client can be shared across threads and event loops.
    """

    # The Rust side returns an eager asyncio.Future bound to the loop running
    # at call time; wrapping it makes these lazy coroutines like any other
    # async API, so `asyncio.run(client.aenqueue(...))` and `create_task` work.
    async def aenqueue(
        self, task_type: str, payload: bytes | None = None, **options: Unpack[RawEnqueueOptions]
    ) -> _core.TaskInfo:
        """Asynchronously enqueue a task and return its ``TaskInfo``."""
        return await self._aenqueue(task_type, payload, **options)

    async def aping(self) -> None:
        """Asynchronously check connectivity to the configured broker."""
        await self._aping()
