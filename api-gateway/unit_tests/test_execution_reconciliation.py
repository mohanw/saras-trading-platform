"""Focused unit tests for idempotent cumulative broker-fill reconciliation."""
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from brokers.base import OrderStatus
from models import TransactionStatus, TransactionType
from services.portfolio_performance_service import PortfolioPerformanceService
from services.trade_execution_service import TradingExecutionService


class ScalarResult:
    def __init__(self, value):
        self.value = value

    def scalar_one_or_none(self):
        return self.value


class FakeSession:
    def __init__(self, results):
        self.results = list(results)
        self.added = []
        self.commits = 0

    async def execute(self, statement, *args, **kwargs):
        if not self.results:
            raise AssertionError("Unexpected database execute call")
        return self.results.pop(0)

    def add(self, value):
        self.added.append(value)

    async def flush(self):
        return None

    async def commit(self):
        self.commits += 1

    async def refresh(self, value):
        return None


def make_transaction():
    return SimpleNamespace(
        id="tx-1",
        user_id="user-1",
        portfolio_id="portfolio-1",
        asset_id="asset-1",
        broker_order_id="broker-order-1",
        quantity=Decimal("10"),
        filled_quantity=Decimal("0"),
        reserved_cash=Decimal("0"),
        average_fill_price=None,
        price_per_unit=Decimal("10"),
        total_amount=Decimal("100"),
        fees=Decimal("0"),
        net_amount=Decimal("100"),
        transaction_type=TransactionType.BUY,
        status=TransactionStatus.PENDING,
        settlement_date=None,
        updated_at=None,
    )


def make_broker_snapshot(filled, average_price, status=OrderStatus.PARTIALLY_FILLED):
    return SimpleNamespace(
        order_id="broker-order-1",
        symbol="ABC",
        side="buy",
        quantity=Decimal("10"),
        filled_quantity=Decimal(str(filled)),
        average_fill_price=Decimal(str(average_price)) if average_price is not None else None,
        price=None,
        commission=None,
        status=status,
    )


@pytest.mark.asyncio
async def test_reconcile_applies_only_incremental_cumulative_fill(monkeypatch):
    monkeypatch.setattr(
        PortfolioPerformanceService,
        "refresh_snapshot",
        AsyncMock(),
    )

    transaction = make_transaction()
    portfolio = SimpleNamespace(
        id="portfolio-1",
        user_id="user-1",
        cash_balance=Decimal("1000"),
    )
    session_holding = SimpleNamespace(
        portfolio_id="portfolio-1",
        asset_id="asset-1",
        quantity=Decimal("0"),
        average_cost=Decimal("0"),
        total_cost=Decimal("0"),
        current_value=Decimal("0"),
        realized_pnl=Decimal("0"),
        unrealized_pnl=Decimal("0"),
        last_updated=None,
    )
    session = FakeSession([
        ScalarResult(transaction),  # transaction lock
        ScalarResult("ABC"),        # asset symbol verification
        ScalarResult(portfolio),    # portfolio lock
        ScalarResult(session_holding),  # existing empty holding
        ScalarResult(transaction),  # second poll transaction lock
        ScalarResult("ABC"),        # second poll asset symbol
        ScalarResult(transaction),  # third poll transaction lock
        ScalarResult("ABC"),        # third poll asset symbol
        ScalarResult(portfolio),    # increased fill portfolio lock
        ScalarResult(session_holding),  # existing holding
    ])

    first = await TradingExecutionService.reconcile_order(
        session=session,
        transaction_id=transaction.id,
        broker_order=make_broker_snapshot("5", "10"),
        refresh_snapshot=False,
    )
    assert first.filled_quantity == Decimal("5")
    assert portfolio.cash_balance == Decimal("950")
    assert session_holding.quantity == Decimal("5")

    # Replaying the exact same broker snapshot must not debit cash or add shares.
    second = await TradingExecutionService.reconcile_order(
        session=session,
        transaction_id=transaction.id,
        broker_order=make_broker_snapshot("5", "10"),
        refresh_snapshot=False,
    )
    assert second.filled_quantity == Decimal("5")
    assert portfolio.cash_balance == Decimal("950")
    assert session_holding.quantity == Decimal("5")

    # A later cumulative snapshot applies only the additional five shares.
    third = await TradingExecutionService.reconcile_order(
        session=session,
        transaction_id=transaction.id,
        broker_order=make_broker_snapshot("10", "11", OrderStatus.FILLED),
        refresh_snapshot=False,
    )
    assert third.filled_quantity == Decimal("10")
    assert third.status == TransactionStatus.EXECUTED
    assert portfolio.cash_balance == Decimal("890")
    assert session_holding.quantity == Decimal("10")
    assert session_holding.current_value == Decimal("110")
    assert session_holding.unrealized_pnl == Decimal("0")
    assert session_holding.total_cost == Decimal("110")
    assert session_holding.average_cost == Decimal("11")


@pytest.mark.asyncio
async def test_reconcile_fails_closed_when_new_fill_has_no_price():
    transaction = make_transaction()
    session = FakeSession([ScalarResult(transaction), ScalarResult("ABC")])

    with pytest.raises(ValueError, match="no valid average fill price"):
        await TradingExecutionService.reconcile_order(
            session=session,
            transaction_id=transaction.id,
            broker_order=make_broker_snapshot("2", None),
            refresh_snapshot=False,
        )

    assert transaction.filled_quantity == Decimal("0")
    assert session.commits == 0


@pytest.mark.asyncio
async def test_reconcile_rejects_portfolio_owner_mismatch():
    transaction = make_transaction()
    portfolio = SimpleNamespace(
        id="portfolio-1",
        user_id="some-other-user",
        cash_balance=Decimal("1000"),
    )
    session = FakeSession([
        ScalarResult(transaction),
        ScalarResult("ABC"),
        ScalarResult(portfolio),
    ])

    with pytest.raises(ValueError, match="ownership"):
        await TradingExecutionService.reconcile_order(
            session=session,
            transaction_id=transaction.id,
            broker_order=make_broker_snapshot("2", "10"),
            refresh_snapshot=False,
        )

    assert transaction.filled_quantity == Decimal("0")
    assert session.commits == 0
