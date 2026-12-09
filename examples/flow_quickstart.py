"""Declarative typed DAG quickstart with ``spater.flow``.

Demonstrates:
  - Plain business functions (zero Spater imports in business logic)
  - @Job.define with automatic parallel steps, exhaustive f.branch(...), f.map(...), and Retry(...)
  - Inspecting the static DAG (ASCII edge list + Mermaid diagram)
  - Running on ``memory://flow-quickstart`` with Runner(..., concurrency=4)
  - Reading typed Succeeded.value, inspecting step attempt history, and calling runner.rerun(...)

Run with zero external services:

    uv run --no-sync python examples/flow_quickstart.py
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass
from datetime import timedelta

from spater.flow import Builder, Failed, Graph, Job, Ref, Retry, Runner, Succeeded
from spater.testing import reset_memory

# ---------------------------------------------------------------------------
# 1. Plain business logic (no Spater imports or decorators required)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LineItem:
    sku: str
    qty: int
    unit_cents: int


@dataclass(frozen=True)
class Order:
    order_id: str
    customer_email: str
    items: list[LineItem]
    risk_score: int  # 0-100


@dataclass(frozen=True)
class InventoryCheck:
    in_stock: bool


@dataclass(frozen=True)
class FraudCheck:
    risk_score: int


@dataclass(frozen=True)
class Approved:
    order_id: str


@dataclass(frozen=True)
class NeedsReview:
    order_id: str
    reason: str


@dataclass(frozen=True)
class Rejected:
    reason: str


@dataclass(frozen=True)
class PricedLine:
    sku: str
    subtotal_cents: int


@dataclass(frozen=True)
class Charge:
    charge_id: str
    total_cents: int


@dataclass(frozen=True)
class OrderReceipt:
    order_id: str
    charge_id: str
    total_cents: int
    line_count: int


# Track payment attempts per order so attempt #1 raises a transient ConnectionError.
_charge_attempts: Counter[str] = Counter()


async def check_inventory(order: Order) -> InventoryCheck:
    await asyncio.sleep(0.01)
    return InventoryCheck(in_stock=all(item.qty > 0 for item in order.items))


async def check_fraud(order: Order) -> FraudCheck:
    await asyncio.sleep(0.01)
    return FraudCheck(risk_score=order.risk_score)


def evaluate_order(
    order: Order,
    inventory: InventoryCheck,
    fraud: FraudCheck,
) -> Approved | NeedsReview | Rejected:
    if not inventory.in_stock:
        return Rejected(reason="out of stock")
    if fraud.risk_score >= 80:
        return Rejected(reason=f"fraud score {fraud.risk_score} exceeds threshold")
    if fraud.risk_score >= 50:
        return NeedsReview(order_id=order.order_id, reason="elevated risk score")
    return Approved(order_id=order.order_id)


def manual_approve(review: NeedsReview) -> Approved:
    return Approved(order_id=review.order_id)


def extract_items(order: Order) -> list[LineItem]:
    return order.items


def price_line(item: LineItem) -> PricedLine:
    return PricedLine(sku=item.sku, subtotal_cents=item.qty * item.unit_cents)


async def charge_payment(order: Order, lines: list[PricedLine]) -> Charge:
    _charge_attempts[order.order_id] += 1
    if _charge_attempts[order.order_id] == 1:
        raise ConnectionError("payment gateway temporarily unavailable")
    total_cents = sum(line.subtotal_cents for line in lines)
    return Charge(charge_id=f"ch_{order.order_id}_{_charge_attempts[order.order_id]}", total_cents=total_cents)


def build_receipt(order: Order, lines: list[PricedLine], charge: Charge) -> OrderReceipt:
    return OrderReceipt(
        order_id=order.order_id,
        charge_id=charge.charge_id,
        total_cents=charge.total_cents,
        line_count=len(lines),
    )


# ---------------------------------------------------------------------------
# 2. Declarative DAG wiring (validated eagerly at import/definition time)
# ---------------------------------------------------------------------------


@Job.define("price_item")
def PRICE_ITEM(f: Builder, item: Ref[LineItem]) -> Ref[PricedLine]:
    return f.step(price_line, item)


@Job.define("fulfill_order")
def FULFILL_ORDER(f: Builder, order: Ref[Order]) -> Ref[OrderReceipt]:
    # Independent steps run concurrently automatically up to Runner(..., concurrency=...).
    inventory = f.step(check_inventory, order)
    fraud = f.step(check_fraud, order)

    decision = f.step(evaluate_order, order, inventory, fraud)
    approved = f.branch(
        decision,
        {
            Approved: lambda _, ok: ok,
            NeedsReview: lambda b, review: b.step(manual_approve, review),
            Rejected: lambda b, _: b.fail("order rejected by policy"),
        },
    )

    items = f.step(extract_items, order, after=approved)
    priced = f.map(PRICE_ITEM, items, max_parallel=4)
    charge = f.step(
        charge_payment,
        order,
        priced,
        retry=Retry(on=ConnectionError, max=3, after=timedelta(milliseconds=20), backoff=2.0),
    )
    return f.step(build_receipt, order, priced, charge)


# ---------------------------------------------------------------------------
# 3. Graph rendering helper + execution demo
# ---------------------------------------------------------------------------


def render_ascii(graph: Graph) -> str:
    """Format a compact ASCII summary from `graph.nodes` and `graph.edges`."""
    labels = {node.id: node.label for node in graph.nodes}
    lines = [f"Job: {graph.job} ({len(graph.nodes)} nodes, {len(graph.edges)} edges)"]
    for edge in graph.edges:
        arrow = f"--[{edge.label}]-->" if edge.label else "-->"
        lines.append(f"  {labels[edge.src]} {arrow} {labels[edge.dst]}")
    return "\n".join(lines)


async def main() -> None:
    url = "memory://flow-quickstart"
    reset_memory(url)
    _charge_attempts.clear()

    graph = FULFILL_ORDER.graph()
    print("1) Static DAG (ASCII summary)")
    print(render_ascii(graph))
    print()

    print("2) Static DAG (Mermaid via job.graph().to_mermaid())")
    print(graph.to_mermaid())
    print()

    order = Order(
        order_id="ord-500",
        customer_email="ada@example.com",
        items=[
            LineItem(sku="book-python", qty=2, unit_cents=3500),
            LineItem(sku="mug-rust", qty=1, unit_cents=1800),
            LineItem(sku="sticker-pack", qty=3, unit_cents=400),
        ],
        risk_score=60,  # triggers NeedsReview -> manual_approve branch
    )

    try:
        async with Runner(url, concurrency=4) as runner:
            print("3) Run order through Runner('memory://flow-quickstart', concurrency=4)")
            result = await runner.run(FULFILL_ORDER, order)
            assert isinstance(result, Succeeded)
            print(f"   Outcome: Succeeded(run_id={result.run_id!r})")
            print(f"   Value:   {result.value}\n")

            print("4) Inspect step attempt history via runner.inspect(result.run_id)")
            inspection = await runner.inspect(result.run_id)
            for att in inspection["attempts"]:
                err = f" ({att['error']})" if att.get("error") else ""
                print(f"   - {att['node_id']:<20} attempt {att['attempt']}: {att['status']}{err}")
            print(f"   Mapped child runs: {len(inspection['children'])} (job={PRICE_ITEM.name!r})\n")

            print("5) Rerun the same input via runner.rerun(FULFILL_ORDER, result.run_id)")
            rerun = await runner.rerun(FULFILL_ORDER, result.run_id)
            assert isinstance(rerun, Succeeded)
            rerun_info = await runner.inspect(rerun.run_id)
            print(f"   Rerun id: {rerun.run_id!r} (rerun_of={rerun_info['rerun_of']!r})")
            print(f"   Value:    {rerun.value}\n")

            print("6) Rejected branch example (typed Failed outcome)")
            risky = Order(
                order_id="ord-999",
                customer_email="fraud@example.com",
                items=[LineItem(sku="gpu-rig", qty=1, unit_cents=250_000)],
                risk_score=95,
            )
            failed = await runner.run(FULFILL_ORDER, risky)
            assert isinstance(failed, Failed)
            print(f"   Outcome: Failed(node_id={failed.node_id!r}, reason={failed.reason!r})")
    finally:
        reset_memory(url)


if __name__ == "__main__":
    asyncio.run(main())
