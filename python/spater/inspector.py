from __future__ import annotations

from spater import _core


class Inspector(_core.Inspector):
    """Inspect and administer queues, tasks, workers, and schedulers.

    Accepts ``redis://`` (compatible with Go asynq's ``Inspector``),
    ``postgresql://`` / ``postgres://``, or ``memory://<name>`` URLs.

    ``state`` arguments take ``"pending"``, ``"active"``, ``"scheduled"``,
    ``"retry"``, ``"archived"``, ``"completed"``, ``"queued"``, or
    ``"aggregating"`` (the latter requires ``group=``).
    """

    async def aget_task_info(self, queue: str, task_id: str) -> _core.TaskInfo:
        """Asynchronously fetch metadata and state for a single task."""
        return await self._aget_task_info(queue, task_id)

    async def alist_by_concurrency_key(self, concurrency_key: str, *, queue: str | None = None) -> list[_core.TaskInfo]:
        """Asynchronously list active, pending, retrying, and queued tasks for ``concurrency_key``."""
        return await self._alist_by_concurrency_key(concurrency_key, queue=queue)

    def list_queued_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List tasks waiting in ``queue`` behind an active task with the same ``concurrency_key``."""
        return self.list_tasks(queue, "queued", page=page, size=size)

    def list_pending_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List pending tasks in ``queue``."""
        return self.list_tasks(queue, "pending", page=page, size=size)

    def list_active_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List currently active (in-flight) tasks in ``queue``."""
        return self.list_tasks(queue, "active", page=page, size=size)

    def list_scheduled_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List delayed tasks scheduled for future execution in ``queue``."""
        return self.list_tasks(queue, "scheduled", page=page, size=size)

    def list_retry_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List failed tasks awaiting retry in ``queue``."""
        return self.list_tasks(queue, "retry", page=page, size=size)

    def list_archived_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List archived (dead-lettered) tasks in ``queue``."""
        return self.list_tasks(queue, "archived", page=page, size=size)

    def list_completed_tasks(self, queue: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List retained completed tasks in ``queue``."""
        return self.list_tasks(queue, "completed", page=page, size=size)

    def list_aggregating_tasks(self, queue: str, group: str, *, page: int = 1, size: int = 30) -> list[_core.TaskInfo]:
        """List tasks waiting in ``group`` for batch aggregation in ``queue``."""
        return self.list_tasks(queue, "aggregating", group=group, page=page, size=size)
