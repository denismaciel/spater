"""Declarative typed DAGs: plain business functions wired with explicit `Ref[T]` handles.

Business code stays plain Python with type annotations and zero Spater imports.
A wiring module defines a `Job` with `@Job.define(...)`, validated immediately::

    from spater.flow import Builder, Job, Ref

    @Job.define("nightly_report", provides=[DB])
    def NIGHTLY(f: Builder, day: Ref[Day]) -> Ref[Report]:
        rows = f.step(reports.extract, day)
        report = f.step(reports.transform, day, rows)
        f.step(reports.load, report)
        return report

Independent steps run concurrently up to `Runner(..., concurrency=...)`.
Runner executes a job directly; FlowQueue dispatches whole jobs through a Spater worker.
"""

from spater.context import Context
from spater.options import CoalescePolicy

from ._executor import LocalExecutor, StepCall, StepErrorHandler, StepExecutor, StepMiddleware, StepNext
from ._graph import Graph, GraphEdge, GraphNode
from ._nodes import (
    Builder,
    DuplicatePolicy,
    FlowError,
    FlowFailure,
    Job,
    PerStep,
    PerWorker,
    Problem,
    Ref,
    Retry,
    RunExistsError,
)
from ._ops import ApiError, Operations
from ._run_queue import FlowQueue
from ._runner import Runner
from ._types import Failed, Succeeded

__all__ = [
    "ApiError",
    "Builder",
    "CoalescePolicy",
    "Context",
    "DuplicatePolicy",
    "Failed",
    "FlowError",
    "FlowFailure",
    "FlowQueue",
    "Graph",
    "GraphEdge",
    "GraphNode",
    "Job",
    "LocalExecutor",
    "Operations",
    "PerStep",
    "PerWorker",
    "Problem",
    "Ref",
    "Retry",
    "RunExistsError",
    "Runner",
    "StepCall",
    "StepErrorHandler",
    "StepExecutor",
    "StepMiddleware",
    "StepNext",
    "Succeeded",
]
