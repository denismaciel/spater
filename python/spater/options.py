"""Typed keyword options for registering and enqueuing tasks.

Used as `**options: Unpack[EnqueueOptions]`, so type checkers flag
misspelled or mistyped options at the call site.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Literal, TypedDict

Duration = float | timedelta
CoalescePolicy = Literal["keep_latest", "keep_first"]
TaskConcurrencyKey = str | Callable[..., str]


class TaskOptions(TypedDict, total=False):
    """Defaults set on `@app.task(...)`; each enqueue can override them."""

    queue: str
    max_retry: int
    timeout: Duration
    deadline: datetime
    unique: Duration
    retention: Duration
    group: str
    headers: dict[str, str]
    concurrency_key: TaskConcurrencyKey | None
    coalesce: CoalescePolicy | None


class EnqueueOptions(TypedDict, total=False):
    """Options for a single enqueue."""

    queue: str
    max_retry: int
    timeout: Duration
    deadline: datetime
    unique: Duration
    retention: Duration
    group: str
    headers: dict[str, str]
    concurrency_key: str | None
    coalesce: CoalescePolicy | None
    task_id: str
    process_at: datetime
    process_in: Duration


class RawEnqueueOptions(TypedDict, total=False):
    """Options for a single raw ``Client.enqueue`` / ``Client.aenqueue`` call."""

    queue: str
    max_retry: int
    timeout: Duration
    deadline: datetime
    unique: Duration
    retention: Duration
    group: str
    headers: dict[str, str]
    concurrency_key: str | None
    coalesce: CoalescePolicy | None
    task_id: str
    process_at: datetime
    process_in: Duration
