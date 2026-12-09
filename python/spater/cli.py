"""Command line: run workers/schedulers for an app, inspect queues.

spater worker myproj.tasks:app -q critical=6 -q default=3 -c 20
spater worker myproj.tasks:app --processes 4
spater scheduler myproj.tasks:app
spater inspect queues --url redis://localhost:6379/0
spater inspect tasks default retry --url postgresql://app@localhost/app
"""

from __future__ import annotations

import argparse
import importlib
import json
import logging
import os
import sys
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

from spater import _core
from spater.worker import DEFAULT_REDIS_URL

_INSPECT_SPECS: dict[str, tuple[int, int, str]] = {
    "queues": (0, 0, "spater inspect queues"),
    "queue": (1, 1, "spater inspect queue <queue>"),
    "history": (1, 2, "spater inspect history <queue> [days]"),
    "tasks": (2, 2, "spater inspect tasks <queue> <state>"),
    "task": (2, 2, "spater inspect task <queue> <task-id>"),
    "servers": (0, 0, "spater inspect servers"),
    "schedulers": (0, 0, "spater inspect schedulers"),
    "groups": (1, 1, "spater inspect groups <queue>"),
    "pause": (1, 1, "spater inspect pause <queue>"),
    "unpause": (1, 1, "spater inspect unpause <queue>"),
    "run": (2, 2, "spater inspect run <queue> <task-id>"),
    "archive": (2, 2, "spater inspect archive <queue> <task-id>"),
    "delete": (2, 2, "spater inspect delete <queue> <task-id>"),
    "cancel": (1, 1, "spater inspect cancel <task-id>"),
    "delete-queue": (1, 1, "spater inspect delete-queue <queue>"),
}

_URL_HELP = "broker URL (redis://, postgresql://, or memory://; overrides the app's URL; --redis is an alias)"
_INSPECT_URL_HELP = (
    f"broker URL (redis://, postgresql://, or memory://; default: $SPATER_URL or {DEFAULT_REDIS_URL}; "
    "--redis is an alias)"
)

_ROOT_EPILOG = """examples:
  spater worker myapp.tasks:app -q critical=6 -q default=3 -c 20
  spater worker myapp.tasks:app --processes 4
  spater scheduler myapp.tasks:app --location Europe/Berlin
  spater inspect queues --url redis://localhost:6379/0
  spater inspect tasks default retry --url postgresql://app@localhost/app"""

_WORKER_EPILOG = """examples:
  spater worker myapp.tasks:app
  spater worker myapp.tasks:app -q critical=6 -q default=3 -c 20
  spater worker myapp.tasks:app --processes 4 --url postgresql://app@localhost/app"""

_SCHEDULER_EPILOG = """examples:
  spater scheduler myapp.tasks:app
  spater scheduler myapp.tasks:app --location Europe/Berlin
  spater scheduler myapp.tasks:app --url postgresql://app@localhost/app"""

_INSPECT_EPILOG = """commands:
  queues                     list all queues and their stats
  queue <queue>              show stats for a single queue
  history <queue> [days]     show daily stats (default: 7 days)
  tasks <queue> <state>      list tasks (pending|active|scheduled|retry|archived|completed)
  task <queue> <task-id>     show details for a single task
  servers                    list active worker servers
  schedulers                 list registered scheduler entries
  groups <queue>             list task groups and counts in a queue
  pause <queue>              pause dequeuing from a queue
  unpause <queue>            resume dequeuing from a queue
  run <queue> <task-id>      promote a task to pending immediately
  archive <queue> <task-id>  move a task to archived state
  delete <queue> <task-id>   delete a task
  cancel <task-id>           request cancellation of an active task
  delete-queue <queue>       delete an empty queue (pass --force for non-empty)

examples:
  spater inspect queues
  spater inspect tasks default retry --page 1 --size 20
  spater inspect queue critical --url postgresql://app@localhost/app
  SPATER_URL=redis://localhost:6379/0 spater inspect servers"""


def load_app(ref: str) -> Any:
    from spater.app import Asynq

    module_name, sep, attr = ref.partition(":")
    if not sep or not module_name or not attr:
        raise SystemExit(f"expected 'module:attribute' (for example 'myapp.tasks:app'), got {ref!r}")
    cwd = os.getcwd()
    if not sys.path or sys.path[0] != cwd:
        sys.path.insert(0, cwd)
    try:
        obj: Any = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        missing = exc.name or module_name
        if missing == module_name or module_name.startswith(f"{missing}."):
            raise SystemExit(
                f"could not import module {module_name!r}: {exc}. "
                "Check the module path, current working directory, or PYTHONPATH."
            ) from None
        raise SystemExit(f"could not import {module_name!r}: missing dependency {missing!r} ({exc})") from None
    for part in attr.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError:
            raise SystemExit(f"attribute {attr!r} not found in module {module_name!r}") from None
    if callable(obj) and not isinstance(obj, Asynq):
        obj = obj()
    if not isinstance(obj, Asynq):
        raise SystemExit(f"{ref!r} is not an Asynq app (got {type(obj).__name__})")
    return obj


def parse_queues(values: list[str] | None) -> dict[str, int] | None:
    if not values:
        return None
    queues: dict[str, int] = {}
    for v in values:
        name, _, weight = v.partition("=")
        try:
            queues[name] = int(weight) if weight else 1
        except ValueError:
            raise SystemExit(
                f"invalid queue weight in {v!r}: expected 'name[=weight]' with an integer weight"
            ) from None
    return queues


def strip_option(argv: Sequence[str], name: str) -> list[str]:
    """Removes `name VALUE` and `name=VALUE` from argv."""
    out: list[str] = []
    skip = False
    for a in argv:
        if skip:
            skip = False
        elif a == name:
            skip = True
        elif not a.startswith(name + "="):
            out.append(a)
    return out


def _jsonable(v: Any) -> Any:
    if isinstance(v, (datetime,)):
        return v.isoformat()
    if isinstance(v, timedelta):
        return v.total_seconds()
    if isinstance(v, bytes):
        try:
            return v.decode()
        except UnicodeDecodeError:
            return v.hex()
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, dict):
        return {k: _jsonable(x) for k, x in v.items()}
    if hasattr(v, "__class__") and v.__class__.__module__ == "spater._core":
        return {k: _jsonable(getattr(v, k)) for k in dir(v) if not k.startswith("_") and not callable(getattr(v, k))}
    return v


def _print(v: Any) -> None:
    print(json.dumps(_jsonable(v), indent=2, sort_keys=True))


def cmd_worker(args: argparse.Namespace, argv: Sequence[str]) -> int:
    if args.processes > 1:
        from spater.prefork import Supervisor

        return Supervisor([*strip_option(argv, "--processes"), "--processes", "1"], args.processes).run()
    app = load_app(args.app)
    if args.url:
        app.redis_url = args.url
    options: dict[str, Any] = {"shutdown_timeout": args.shutdown_timeout}
    if args.concurrency:
        options["concurrency"] = args.concurrency
    if (queues := parse_queues(args.queue)) is not None:
        options["queues"] = queues
    if args.strict:
        options["strict_priority"] = True
    app.run_worker(**options)
    return 0


def cmd_scheduler(args: argparse.Namespace, argv: Sequence[str]) -> int:
    app = load_app(args.app)
    if args.url:
        app.redis_url = args.url
    app.run_scheduler(location=args.location)
    return 0


def cmd_inspect(args: argparse.Namespace, argv: Sequence[str]) -> int:
    from spater.inspector import Inspector

    a = args.args
    min_args, max_args, usage = _INSPECT_SPECS[args.what]
    if not (min_args <= len(a) <= max_args):
        print(f"usage: {usage}", file=sys.stderr)
        return 2

    url = args.url or os.environ.get("SPATER_URL") or DEFAULT_REDIS_URL
    try:
        i = Inspector(url)
        match args.what:
            case "queues":
                _print([i.get_queue_info(q) for q in i.queues()])
            case "queue":
                _print(i.get_queue_info(a[0]))
            case "history":
                days = int(a[1]) if len(a) > 1 else 7
                _print(i.history(a[0], days=days))
            case "tasks":
                _print(i.list_tasks(a[0], a[1], page=args.page, size=args.size))
            case "task":
                _print(i.get_task_info(a[0], a[1]))
            case "servers":
                _print(i.servers())
            case "schedulers":
                _print(i.scheduler_entries())
            case "groups":
                _print(i.groups(a[0]))
            case "pause":
                i.pause_queue(a[0])
            case "unpause":
                i.unpause_queue(a[0])
            case "run":
                i.run_task(a[0], a[1])
            case "archive":
                i.archive_task(a[0], a[1])
            case "delete":
                i.delete_task(a[0], a[1])
            case "cancel":
                i.cancel_processing(a[0])
            case "delete-queue":
                i.delete_queue(a[0], force=args.force)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="spater",
        description=__doc__.split("\n")[0],
        epilog=_ROOT_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("-V", "--version", action="version", version=f"%(prog)s {_core.version()}")
    p.add_argument(
        "--log-level",
        default=os.environ.get("SPATER_LOG_LEVEL", "info"),
        help="logging level (default: $SPATER_LOG_LEVEL or 'info')",
    )
    sub = p.add_subparsers(dest="command", required=True)

    w = sub.add_parser(
        "worker",
        help="process tasks for an Asynq app",
        description="Start a worker that dequeues and executes tasks for an Asynq app.",
        epilog=_WORKER_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    w.add_argument("app", help="module:attribute (or factory callable) of the Asynq app")
    w.add_argument("--url", "--redis", dest="url", help=_URL_HELP)
    w.add_argument("-c", "--concurrency", type=int, help="maximum number of concurrent task handlers")
    w.add_argument(
        "-q",
        "--queue",
        action="append",
        metavar="NAME[=WEIGHT]",
        help="queue to process with optional priority weight, repeatable",
    )
    w.add_argument("--strict", action="store_true", help="strict queue priority (higher weight always goes first)")
    w.add_argument(
        "--shutdown-timeout",
        type=float,
        default=8,
        metavar="SECONDS",
        help="graceful shutdown timeout in seconds (default: 8)",
    )
    w.add_argument("--processes", type=int, default=1, metavar="N", help="worker processes to run (default: 1)")
    w.set_defaults(func=cmd_worker)

    s = sub.add_parser(
        "scheduler",
        help="enqueue @app.periodic tasks",
        description="Run the cron scheduler for an Asynq app's @app.periodic tasks.",
        epilog=_SCHEDULER_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    s.add_argument("app", help="module:attribute (or factory callable) of the Asynq app")
    s.add_argument("--url", "--redis", dest="url", help=_URL_HELP)
    s.add_argument("--location", default="UTC", metavar="TZ", help="IANA time zone for cron specs (default: UTC)")
    s.set_defaults(func=cmd_scheduler)

    i = sub.add_parser(
        "inspect",
        help="inspect queues, tasks, workers, and schedulers",
        description="Inspect queue stats, tasks, servers, and scheduler entries, or run queue/task actions.",
        epilog=_INSPECT_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    i.add_argument("what", choices=list(_INSPECT_SPECS), help="inspection query or administrative action")
    i.add_argument("args", nargs="*", help="arguments for the selected action (see commands below)")
    i.add_argument("--url", "--redis", dest="url", help=_INSPECT_URL_HELP)
    i.add_argument("--page", type=int, default=1, help="page number for paginated listings (default: 1)")
    i.add_argument("--size", type=int, default=30, help="items per page for paginated listings (default: 30)")
    i.add_argument("--force", action="store_true", help="force deletion of a non-empty queue (with delete-queue)")
    i.set_defaults(func=cmd_inspect)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    _core.reset_log_cache()
    try:
        return int(args.func(args, argv))
    except _core.AsynqError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
