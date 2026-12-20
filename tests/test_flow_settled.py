"""Settled child calls across the in-memory and PostgreSQL stores."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta

import pytest
from spater.flow import Builder, Failed, FlowError, FlowFailure, Job, Ref, Retry, Runner, Succeeded
from spater.flow._runner import Parked
from spater.testing import advance_time


@pytest.fixture(params=["memory_url", "pg_url"], ids=["memory", "postgres"])
def url(request):
    return request.getfixturevalue(request.param)


def checked(n: int) -> int:
    if n < 0:
        raise ValueError(f"negative: {n}")
    return n + 1


@Job.define("checked")
def CHECKED(f: Builder, n: Ref[int]) -> Ref[int]:
    return f.step(checked, n)


def unwrap(outcome: Succeeded[int]) -> int:
    return outcome.value


def fallback(failure: Failed) -> int:
    assert "negative" in failure.reason
    return -1


@Job.define("optional")
def OPTIONAL(f: Builder, n: Ref[int]) -> Ref[int]:
    result = f.try_call(CHECKED, n)
    return f.branch(result, {Succeeded: lambda b, ok: b.step(unwrap, ok), Failed: lambda b, err: b.step(fallback, err)})


@Job.define("batch")
def BATCH(f: Builder, items: Ref[list[int]]) -> Ref[list[Succeeded[int] | Failed]]:
    return f.map_settled(CHECKED, items, max_parallel=2)


async def test_settled_outcomes_branch_and_round_trip(url):
    async with Runner(url) as r:
        for n in (1, -2):
            result = await r.run(OPTIONAL, n)
            assert isinstance(result, Succeeded) and result.value == (2 if n == 1 else -1)
        empty = await r.run(BATCH, [])
        assert isinstance(empty, Succeeded) and empty.value == []
        batch = await r.run(BATCH, [3, -1, 0, -2, 8])
        assert isinstance(batch, Succeeded)
        assert [x.value if isinstance(x, Succeeded) else x.node_id for x in batch.value] == [
            4,
            "checked",
            1,
            "checked",
            9,
        ]
        assert [x.reason for x in batch.value if isinstance(x, Failed)] == [
            "ValueError: negative: -1",
            "ValueError: negative: -2",
        ]
        assert [(await r.inspect(x.run_id))["status"] for x in batch.value] == [
            "succeeded",
            "failed",
            "succeeded",
            "failed",
            "succeeded",
        ]
        assert await r.run(BATCH, [3, -1, 0, -2, 8], run_id=batch.run_id, on_duplicate="use_existing") == batch


async def test_nested_failure_retries_and_compensates_only_the_failed_subtree(url):
    attempts: Counter[int] = Counter()
    cleanups: list[str] = []

    async def work(n: int) -> None:
        attempts[n] += 1
        checked(n)

    async def cleanup(failure: FlowFailure) -> None:
        cleanups.append(failure.run_id)

    @Job.define("leaf")
    def leaf(f: Builder, n: Ref[int]) -> None:
        f.on_fail(cleanup)
        f.step(work, n, retry=Retry(on=ValueError, max=2, after=timedelta(microseconds=1)))

    @Job.define("nested")
    def nested(f: Builder, n: Ref[int]) -> None:
        f.on_fail(cleanup)
        f.call(leaf, n)

    @Job.define("parent")
    def parent(f: Builder, items: Ref[list[int]]) -> Ref[list[Succeeded[None] | Failed]]:
        f.on_fail(cleanup)
        return f.map_settled(nested, items)

    async with Runner(url) as r:
        result = await r.run(parent, [-1, 1])
        assert isinstance(result, Succeeded)
        bad, good = result.value
        assert isinstance(bad, Failed) and bad.node_id == "call_leaf"
        assert isinstance(good, Succeeded) and good.value is None
        assert attempts == {-1: 2, 1: 1}
        (failed_leaf,) = (await r.inspect(bad.run_id))["children"]
        assert failed_leaf["status"] == "failed"
        assert cleanups == [failed_leaf["id"], bad.run_id]


async def test_settled_replacement_preserves_outcomes_and_cancellation(memory_url):
    calls: list[int] = []

    async def attempt(n: int) -> int:
        calls.append(n)
        return checked(n)

    @Job.define("child")
    def child(f: Builder, n: Ref[int]) -> Ref[int]:
        value = f.step(attempt, n)
        f.sleep(timedelta(minutes=1), after=value)
        return value

    @Job.define("waiting")
    def waiting(f: Builder, items: Ref[list[int]]) -> Ref[list[Succeeded[int] | Failed]]:
        return f.map_settled(child, items, max_parallel=2)

    async with Runner(memory_url) as r:
        run_id = await r.prepare(waiting, input=[-1, 2, 3])
        assert isinstance(await r.deliver(waiting, run_id), Parked)
        assert sorted(calls) == [-1, 2, 3]
    async with Runner(memory_url) as r:
        advance_time(memory_url, 61)
        result = await r.deliver(waiting, run_id)
        assert isinstance(result, Succeeded)
        assert [type(x) for x in result.value] == [Failed, Succeeded, Succeeded]
        assert sorted(calls) == [-1, 2, 3]
        other = await r.prepare(waiting, input=[1, 2])
        assert isinstance(await r.deliver(waiting, other), Parked)
        await r.cancel(other)
        assert {c["status"] for c in (await r.inspect(other))["children"]} == {"cancelled"}


def test_checked_payload_type_and_legacy_fail_fast_definition():
    def wrong(ok: Succeeded[str]) -> str:
        return ok.value

    with pytest.raises(FlowError, match="type-mismatch"):

        @Job.define("bad")
        def bad(f: Builder, n: Ref[int]) -> Ref[str]:
            return f.branch(
                f.try_call(CHECKED, n), {Succeeded: lambda b, v: b.step(wrong, v), Failed: lambda b, _: b.fail("bad")}
            )

    @Job.define("batch")
    def legacy(f: Builder, items: Ref[list[int]]) -> Ref[list[int]]:
        return f.map(CHECKED, items, max_parallel=2)

    assert legacy.digest != BATCH.digest
    assert "map_settled" in BATCH.graph().to_mermaid()


async def test_failure_after_redelivery_leaves_other_parent_branches_running(memory_url):
    @Job.define("slow")
    def slow(f: Builder) -> None:
        f.sleep(timedelta(minutes=2))

    def fail() -> None:
        raise ValueError("unavailable")

    @Job.define("partial")
    def partial(f: Builder) -> None:
        f.call(slow)
        f.step(fail, after=f.sleep(timedelta(minutes=1)))

    @Job.define("parent")
    def parent(f: Builder) -> Ref[Succeeded[None] | Failed]:
        f.call(slow)
        return f.try_call(partial)

    async with Runner(memory_url) as r:
        run_id = await r.prepare(parent)
        assert isinstance(await r.deliver(parent, run_id), Parked)
        advance_time(memory_url, 61)
        assert isinstance(await r.deliver(parent, run_id), Parked)
        children = {c["job"]: c for c in (await r.inspect(run_id))["children"]}
        assert children["slow"]["status"] == "running"
        assert children["partial"]["status"] == "failed"
        (nested,) = (await r.inspect(children["partial"]["id"]))["children"]
        assert nested["status"] == "cancelled"

    async with Runner(memory_url) as r:
        advance_time(memory_url, 61)
        finished = await r.deliver(parent, run_id)
        assert isinstance(finished, Succeeded) and isinstance(finished.value, Failed)
        assert finished.value.run_id == children["partial"]["id"]
        assert (await r.inspect(children["slow"]["id"]))["status"] == "succeeded"
