"""Safety tests for account isolation and durable queue claims."""
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
import uuid

import pytest

from brokers import OrderSide
from models import ExecutionMode, ExecutionOrderStatus
from services.order_aggregation_service import OrderAggregationService
from services.trade_queue_service import QueuedOrderStatus, TradeQueueService


def make_order_context(
    *,
    user_id=None,
    portfolio_id=None,
    connection_id=None,
    investment_id=None,
    run_id=None,
    asset_id=None,
):
    user_id = user_id or uuid.uuid4()
    portfolio_id = portfolio_id or uuid.uuid4()
    connection_id = connection_id or uuid.uuid4()
    investment_id = investment_id or uuid.uuid4()
    run_id = run_id or uuid.uuid4()
    asset_id = asset_id or uuid.uuid4()

    connection = SimpleNamespace(
        id=connection_id,
        user_id=user_id,
        broker_type="alpaca",
        status="active",
        paper_trading=True,
    )
    investment = SimpleNamespace(
        id=investment_id,
        user_id=user_id,
        portfolio_id=portfolio_id,
        broker_connection_id=connection_id,
        broker_connection=connection,
        current_value=Decimal("1000"),
        investment_amount=Decimal("1000"),
    )
    run = SimpleNamespace(
        id=run_id,
        investment_id=investment_id,
        user_id=user_id,
        execution_mode=ExecutionMode.PAPER,
    )
    order = SimpleNamespace(
        id=uuid.uuid4(),
        asset_id=asset_id,
        symbol="AAPL",
        weight_change=Decimal("10"),
        details={},
        execution_run=run,
        execution_run_id=run_id,
        status=ExecutionOrderStatus.PENDING,
        broker_order_id=None,
    )
    stock_lookup = {
        asset_id: {
            "symbol": "AAPL",
            "current_price": Decimal("100"),
        }
    }
    return order, investment, stock_lookup


@pytest.mark.asyncio
async def test_aggregation_never_crosses_user_or_broker_account():
    first_order, first_investment, first_stock = make_order_context()
    second_order, second_investment, second_stock = make_order_context()

    stock_lookup = {**first_stock, **second_stock}
    investments = {
        first_investment.id: first_investment,
        second_investment.id: second_investment,
    }

    groups = await OrderAggregationService._aggregate_orders_by_symbol(
        [first_order, second_order],
        stock_lookup,
        investments,
    )

    assert len(groups) == 2
    assert {group.user_id for group in groups} == {
        first_investment.user_id,
        second_investment.user_id,
    }
    assert {group.broker_connection_id for group in groups} == {
        first_investment.broker_connection_id,
        second_investment.broker_connection_id,
    }


@pytest.mark.asyncio
async def test_aggregation_only_combines_orders_in_same_run_and_portfolio():
    order_one, investment, stock_lookup = make_order_context()
    order_two = SimpleNamespace(
        id=uuid.uuid4(),
        asset_id=order_one.asset_id,
        symbol="AAPL",
        weight_change=Decimal("10"),
        details={},
        execution_run=order_one.execution_run,
        execution_run_id=order_one.execution_run_id,
        status=ExecutionOrderStatus.PENDING,
        broker_order_id=None,
    )

    groups = await OrderAggregationService._aggregate_orders_by_symbol(
        [order_one, order_two],
        stock_lookup,
        {investment.id: investment},
    )

    assert len(groups) == 1
    assert groups[0].total_quantity == Decimal("2")
    assert groups[0].side == OrderSide.BUY
    assert len(groups[0].user_orders) == 2


@pytest.mark.asyncio
async def test_aggregation_fails_closed_for_connection_owned_by_another_user():
    order, investment, stock_lookup = make_order_context()
    investment.broker_connection.user_id = uuid.uuid4()

    groups = await OrderAggregationService._aggregate_orders_by_symbol(
        [order],
        stock_lookup,
        {investment.id: investment},
    )

    assert groups == []
    assert order.status == ExecutionOrderStatus.FAILED
    assert "ownership mismatch" in order.details["execution_error"].lower()


class MappingResult:
    def __init__(self, rows):
        self.rows = rows

    def mappings(self):
        return self

    def all(self):
        return self.rows


class FakeQueueSession:
    def __init__(self, result=None, rowcount=0):
        self.result = result or MappingResult([])
        self.rowcount = rowcount
        self.statement = None
        self.parameters = None
        self.commits = 0

    async def execute(self, statement, parameters=None):
        self.statement = str(statement)
        self.parameters = parameters or {}
        return SimpleNamespace(
            mappings=self.result.mappings,
            rowcount=self.rowcount,
        )

    async def commit(self):
        self.commits += 1


@pytest.mark.asyncio
async def test_queue_claim_uses_skip_locked_and_commits_lease_before_work():
    session = FakeQueueSession(
        result=MappingResult([{"id": uuid.uuid4(), "execution_order_id": uuid.uuid4()}])
    )
    now = datetime.now(timezone.utc)

    batch_id, claimed = await TradeQueueService._claim_ready_orders(
        session,
        now,
        25,
    )

    sql = " ".join(session.statement.split())
    assert "LIMIT :limit FOR UPDATE SKIP LOCKED" in sql
    assert "SET status = :executing" in sql
    assert session.parameters["limit"] == 25
    assert session.commits == 1
    assert len(claimed) == 1
    assert uuid.UUID(batch_id)


@pytest.mark.asyncio
async def test_stale_queue_claims_are_quarantined_not_requeued():
    session = FakeQueueSession(rowcount=3)

    changed = await TradeQueueService.recover_stale_orders(
        session,
        stale_after_seconds=30,
    )

    assert changed == 3
    assert "reconciliation_required" in session.statement
    assert "automatic retry disabled" in session.statement
    assert "SET status = :reconciliation_required" in session.statement
    assert "SET status = :queued" not in session.statement


def test_submitted_and_partial_queue_states_are_distinct():
    assert QueuedOrderStatus.SUBMITTED.value == "submitted"
    assert QueuedOrderStatus.PARTIALLY_FILLED.value == "partially_filled"
    assert QueuedOrderStatus.PARTIALLY_FILLED_TERMINAL.value == "partially_filled_terminal"
    assert QueuedOrderStatus.RECONCILIATION_REQUIRED.value == "reconciliation_required"
