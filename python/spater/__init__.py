"""Distributed task queue and typed DAG runner for Python, powered by Rust.

Spater implements Go's asynq wire protocol on Redis and supports Postgres
(with transactional enqueue) and in-memory brokers through the same API:

- ``redis://...`` / ``rediss://...`` — Redis backend (asynq wire-compatible)
- ``postgresql://...`` / ``postgres://...`` — Postgres backend
- ``memory://<name>`` — in-process backend for local runs and tests

Core entry points:

- ``Asynq`` — high-level app API for tasks, periodic schedules, middleware,
  lifespan hooks, and workers.
- ``Client`` / ``Worker`` — low-level enqueue and execution APIs.
- ``Inspector`` — queue, task, worker, and scheduler administration.
- ``Scheduler`` — cron-based periodic task scheduler.
- ``spater.flow`` — typed DAG definition and durable execution engine.
- ``spater.testing`` — in-memory broker helpers, virtual clock, and ``run_task``.
"""

from spater._core import TaskInfo, TaskMessage, version
from spater.app import Asynq, TaskDecorator, TaskDef, TaskFailed
from spater.client import Client
from spater.context import Context, TaskContext, current_task
from spater.errors import (
    AsynqError,
    BrokerError,
    DeadlineExceeded,
    DuplicateTaskError,
    FailedPreconditionError,
    HandlerNotFound,
    LeaseExpired,
    PostgresError,
    QueueNotFoundError,
    RateLimited,
    RedisError,
    Retry,
    RevokeTask,
    SkipRetry,
    TaskCanceled,
    TaskIDConflictError,
    TaskNotFoundError,
)
from spater.inspector import Inspector
from spater.options import CoalescePolicy, EnqueueOptions, TaskOptions
from spater.scheduler import Scheduler
from spater.task import Task
from spater.worker import Worker

__version__ = version()

__all__ = [
    "Asynq",
    "AsynqError",
    "BrokerError",
    "Client",
    "CoalescePolicy",
    "Context",
    "DeadlineExceeded",
    "DuplicateTaskError",
    "EnqueueOptions",
    "FailedPreconditionError",
    "HandlerNotFound",
    "Inspector",
    "LeaseExpired",
    "PostgresError",
    "QueueNotFoundError",
    "RateLimited",
    "RedisError",
    "Retry",
    "RevokeTask",
    "Scheduler",
    "SkipRetry",
    "Task",
    "TaskCanceled",
    "TaskContext",
    "TaskDecorator",
    "TaskDef",
    "TaskFailed",
    "TaskIDConflictError",
    "TaskInfo",
    "TaskMessage",
    "TaskNotFoundError",
    "TaskOptions",
    "Worker",
    "__version__",
    "current_task",
    "version",
]
