"""
Unified broker execution and cumulative-fill reconciliation.

The reconciliation path is idempotent for repeated cumulative broker snapshots:
only the increase in broker-reported filled quantity is applied to cash and
holdings. It deliberately fails closed when a broker reports fills without an
average execution price.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Optional, Protocol
from types import SimpleNamespace

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from brokers.base import OrderStatus as BrokerOrderStatus
from models import (
    Asset,
    Portfolio,
    PortfolioHolding,
    TradingTransaction,
    TransactionStatus,
    OrderType,
    TransactionType,
)
from services.portfolio_performance_service import PortfolioPerformanceService

logger = logging.getLogger(__name__)
ZERO = Decimal("0")


class BrokerSubmitter(Protocol):
    async def place_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: Decimal,
        order_type: OrderType,
        price: Optional[Decimal] = None,
        **kwargs: Any,
    ) -> Any:
        ...


@dataclass
class SubmissionResult:
    transaction: TradingTransaction
    broker_order_id: Optional[str]
    status: TransactionStatus
    submitted_at: datetime


class TradingExecutionService:
    """Shared execution pipeline for manual, algorithmic and basket orders."""

    @staticmethod
    async def submit_order(
        *,
        session: AsyncSession,
        transaction: TradingTransaction,
        broker: BrokerSubmitter,
        submission_payload: Dict[str, Any],
    ) -> SubmissionResult:
        """Submit an already-persisted order intent exactly once per call.

        Callers must persist the transaction before calling this method and
        must not automatically retry after a transport exception. The caller
        is responsible for marking an uncertain submission for reconciliation.
        """
        logger.info(
            "[Execution] Submitting transaction %s through %s",
            transaction.id,
            broker.__class__.__name__,
        )
        broker_response = await broker.place_order(**submission_payload)
        broker_order_id = getattr(broker_response, "order_id", None)
        if not broker_order_id:
            raise RuntimeError("Broker accepted the request without returning an order identifier")

        transaction.status = TransactionStatus.PENDING
        transaction.broker_order_id = str(broker_order_id)
        transaction.external_transaction_id = str(broker_order_id)
        transaction.updated_at = datetime.now(timezone.utc)
        await session.flush()

        return SubmissionResult(
            transaction=transaction,
            broker_order_id=str(broker_order_id),
            status=transaction.status,
            submitted_at=transaction.updated_at,
        )

    @staticmethod
    async def reconcile_order(
        *,
        session: AsyncSession,
        transaction_id: Any,
        broker_order: Any,
        refresh_snapshot: bool = True,
    ) -> TradingTransaction:
        """Apply a broker's cumulative order snapshot to the ledger.

        The transaction and portfolio rows are locked while the cumulative
        fill delta is calculated and applied. Repeated snapshots therefore do
        not double-apply the same filled quantity.
        """
        result = await session.execute(
            select(TradingTransaction)
            .where(TradingTransaction.id == transaction_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        transaction = result.scalar_one_or_none()
        if transaction is None:
            raise ValueError("Trading transaction not found")

        broker_id = str(getattr(broker_order, "order_id", "") or "")
        if not broker_id or broker_id != str(transaction.broker_order_id or ""):
            raise ValueError("Broker order identifier does not match the persisted transaction")

        asset_result = await session.execute(
            select(Asset.symbol).where(Asset.id == transaction.asset_id)
        )
        expected_symbol = asset_result.scalar_one_or_none()
        broker_symbol = str(getattr(broker_order, "symbol", "") or "").upper()
        if not expected_symbol or broker_symbol != str(expected_symbol).upper():
            raise ValueError("Broker order symbol does not match the persisted transaction asset")

        expected_side = (
            "buy" if transaction.transaction_type == TransactionType.BUY else "sell"
        )
        broker_side = str(
            getattr(getattr(broker_order, "side", ""), "value", getattr(broker_order, "side", ""))
        ).lower()
        if broker_side != expected_side:
            raise ValueError("Broker order side does not match the persisted transaction")

        reported_order_quantity = Decimal(str(getattr(broker_order, "quantity", ZERO)))
        if reported_order_quantity != Decimal(str(transaction.quantity)):
            raise ValueError("Broker order quantity does not match the persisted transaction")

        reported_filled = Decimal(str(getattr(broker_order, "filled_quantity", ZERO) or ZERO))
        requested = Decimal(str(transaction.quantity))
        previously_filled = Decimal(str(getattr(transaction, "filled_quantity", ZERO) or ZERO))

        if reported_filled < ZERO or reported_filled > requested:
            raise ValueError("Broker-reported filled quantity is outside the requested order quantity")

        fill_applied = False
        locked_portfolio = None
        if reported_filled > previously_filled:
            avg_fill = getattr(broker_order, "average_fill_price", None)
            if avg_fill is None:
                avg_fill = getattr(broker_order, "price", None)
            if avg_fill is None or Decimal(str(avg_fill)) <= ZERO:
                raise ValueError(
                    "Broker reports a new fill but no valid average fill price; ledger was not changed"
                )
            avg_fill = Decimal(str(avg_fill))

            previous_avg = Decimal(str(transaction.average_fill_price or ZERO))
            previous_gross = previously_filled * previous_avg
            cumulative_gross = reported_filled * avg_fill
            incremental_gross = cumulative_gross - previous_gross
            if incremental_gross < ZERO:
                raise ValueError("Broker cumulative fill value moved backwards")

            broker_fee_total = getattr(broker_order, "commission", None)
            previous_fees = Decimal(str(transaction.fees or ZERO))
            if broker_fee_total is None:
                cumulative_fees = previous_fees
            else:
                cumulative_fees = Decimal(str(broker_fee_total))
                if cumulative_fees < previous_fees:
                    raise ValueError("Broker cumulative commission moved backwards")
            incremental_fees = cumulative_fees - previous_fees

            portfolio_result = await session.execute(
                select(Portfolio)
                .where(Portfolio.id == transaction.portfolio_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            locked_portfolio = portfolio_result.scalar_one_or_none()
            if locked_portfolio is None or locked_portfolio.user_id != transaction.user_id:
                raise ValueError("Portfolio ownership could not be verified during fill reconciliation")

            holding_result = await session.execute(
                select(PortfolioHolding)
                .where(
                    PortfolioHolding.portfolio_id == transaction.portfolio_id,
                    PortfolioHolding.asset_id == transaction.asset_id,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            holding = holding_result.scalar_one_or_none()
            cash = Decimal(str(locked_portfolio.cash_balance or ZERO))

            if transaction.transaction_type == TransactionType.BUY:
                cash_delta = incremental_gross + incremental_fees
                reserved_cash = Decimal(str(transaction.reserved_cash or ZERO))
                covered_by_reserve = min(reserved_cash, cash_delta)
                additional_cash_required = cash_delta - covered_by_reserve
                if cash < additional_cash_required:
                    raise ValueError("Confirmed buy fill exceeds available portfolio cash after applying its reservation")
                locked_portfolio.cash_balance = cash - additional_cash_required
                transaction.reserved_cash = reserved_cash - covered_by_reserve

                if holding is None:
                    holding = PortfolioHolding(
                        portfolio_id=transaction.portfolio_id,
                        asset_id=transaction.asset_id,
                        quantity=ZERO,
                        average_cost=ZERO,
                        total_cost=ZERO,
                        current_value=ZERO,
                        realized_pnl=ZERO,
                        unrealized_pnl=ZERO,
                    )
                    session.add(holding)
                    await session.flush()

                old_qty = Decimal(str(holding.quantity or ZERO))
                old_cost = Decimal(str(holding.total_cost or ZERO))
                old_value = Decimal(str(holding.current_value or ZERO))
                incremental_qty = reported_filled - previously_filled
                new_qty = old_qty + incremental_qty
                new_cost = old_cost + incremental_gross + incremental_fees
                new_value = old_value + incremental_gross
                holding.quantity = new_qty
                holding.total_cost = new_cost
                holding.average_cost = new_cost / new_qty if new_qty > ZERO else ZERO
                holding.current_value = new_value
                holding.unrealized_pnl = new_value - new_cost
                holding.last_updated = datetime.now(timezone.utc)

            elif transaction.transaction_type == TransactionType.SELL:
                if holding is None:
                    raise ValueError("Confirmed sell fill has no matching portfolio holding")
                old_qty = Decimal(str(holding.quantity or ZERO))
                incremental_qty = reported_filled - previously_filled
                if old_qty < incremental_qty:
                    raise ValueError("Confirmed sell fill exceeds available portfolio holdings")

                average_cost = Decimal(str(holding.average_cost or ZERO))
                old_value = Decimal(str(holding.current_value or ZERO))
                cost_basis = average_cost * incremental_qty
                realized_delta = incremental_gross - incremental_fees - cost_basis
                new_qty = old_qty - incremental_qty
                holding.quantity = new_qty
                holding.total_cost = max(
                    ZERO,
                    Decimal(str(holding.total_cost or ZERO)) - cost_basis,
                )
                holding.current_value = (
                    old_value * new_qty / old_qty if old_qty > ZERO else ZERO
                )
                holding.unrealized_pnl = (
                    Decimal(str(holding.current_value or ZERO))
                    - Decimal(str(holding.total_cost or ZERO))
                )
                holding.realized_pnl = Decimal(str(holding.realized_pnl or ZERO)) + realized_delta
                holding.last_updated = datetime.now(timezone.utc)
                locked_portfolio.cash_balance = cash + incremental_gross - incremental_fees
            else:
                raise ValueError(f"Unsupported transaction side for ledger posting: {transaction.transaction_type}")

            transaction.filled_quantity = reported_filled
            transaction.average_fill_price = avg_fill
            transaction.price_per_unit = avg_fill
            transaction.total_amount = cumulative_gross
            transaction.fees = cumulative_fees
            transaction.net_amount = (
                cumulative_gross + cumulative_fees
                if transaction.transaction_type == TransactionType.BUY
                else cumulative_gross - cumulative_fees
            )
            fill_applied = True

        broker_status = getattr(broker_order, "status", BrokerOrderStatus.PENDING)
        broker_status_value = str(getattr(broker_status, "value", broker_status)).lower()
        current_filled = Decimal(str(getattr(transaction, "filled_quantity", ZERO) or ZERO))
        order_is_terminal = (
            broker_status_value in {"filled", "cancelled", "canceled", "rejected", "expired"}
            or (current_filled >= requested and requested > ZERO)
        )

        # Release any unused buy-side reservation when the broker confirms a
        # terminal state (including a cancelled order with a partial fill).
        remaining_reserve = Decimal(str(transaction.reserved_cash or ZERO))
        if order_is_terminal and remaining_reserve > ZERO:
            if locked_portfolio is None:
                portfolio_result = await session.execute(
                    select(Portfolio)
                    .where(Portfolio.id == transaction.portfolio_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                locked_portfolio = portfolio_result.scalar_one_or_none()
            if locked_portfolio is None or locked_portfolio.user_id != transaction.user_id:
                raise ValueError("Portfolio ownership could not be verified while releasing order reservation")
            locked_portfolio.cash_balance = Decimal(str(locked_portfolio.cash_balance or ZERO)) + remaining_reserve
            transaction.reserved_cash = ZERO

        if current_filled >= requested and requested > ZERO:
            transaction.status = TransactionStatus.EXECUTED
            transaction.settlement_date = datetime.now(timezone.utc)
        elif broker_status_value in {"cancelled", "canceled"}:
            # Filled quantity remains recorded; CANCELLED describes the
            # unfilled remainder and releases any outstanding sell reservation.
            transaction.status = TransactionStatus.CANCELLED
        elif broker_status_value in {"rejected", "expired"}:
            transaction.status = (
                TransactionStatus.PARTIAL
                if current_filled > ZERO
                else TransactionStatus.FAILED
            )
        elif broker_status_value == "filled":
            # Broker terminal state conflicts with requested quantity. Preserve
            # the confirmed fills but do not leave the remainder reserved.
            transaction.status = TransactionStatus.CANCELLED
            logger.error("Broker marked order %s filled below requested quantity", broker_id)
        elif current_filled > ZERO:
            transaction.status = TransactionStatus.PARTIAL
        else:
            transaction.status = TransactionStatus.PENDING

        transaction.updated_at = datetime.now(timezone.utc)
        await session.commit()
        await session.refresh(transaction)

        if fill_applied and refresh_snapshot:
            try:
                await PortfolioPerformanceService.refresh_snapshot(
                    transaction.portfolio_id,
                    transaction.user_id,
                )
            except Exception:
                # The fill and ledger are committed; snapshot refresh is
                # recoverable and must not cause the broker fill to be replayed.
                logger.exception(
                    "Portfolio snapshot refresh failed after fill reconciliation for %s",
                    transaction.id,
                )

        return transaction

    @staticmethod
    async def finalize_fill(
        *,
        session: AsyncSession,
        transaction: TradingTransaction,
        filled_quantity: Decimal,
        fill_price: Decimal,
        fees: Decimal,
        fill_status: TransactionStatus,
        fill_metadata: Optional[Dict[str, Any]] = None,
        refresh_snapshot: bool = True,
    ) -> TradingTransaction:
        """Compatibility wrapper for callers with a single confirmed fill.

        Uses the same cumulative reconciliation logic as broker polling. It
        requires a persisted broker order identifier to avoid ambiguous writes.
        """
        if fill_metadata:
            existing_notes = transaction.notes or ""
            transaction.notes = (
                f"{existing_notes} | fill: {fill_metadata}"
                if existing_notes
                else f"fill: {fill_metadata}"
            )
            await session.flush()

        if not transaction.broker_order_id:
            raise ValueError("A persisted broker order identifier is required to reconcile a broker fill")

        asset_result = await session.execute(
            select(Asset.symbol).where(Asset.id == transaction.asset_id)
        )
        asset_symbol = asset_result.scalar_one_or_none()
        if not asset_symbol:
            raise ValueError("Transaction asset could not be resolved for broker fill reconciliation")

        expected_side = (
            "buy" if transaction.transaction_type == TransactionType.BUY else "sell"
        )
        snapshot = SimpleNamespace(
            order_id=transaction.broker_order_id,
            symbol=str(asset_symbol).upper(),
            side=expected_side,
            quantity=transaction.quantity,
            filled_quantity=filled_quantity,
            average_fill_price=fill_price,
            price=fill_price,
            commission=fees,
            status=(
                BrokerOrderStatus.FILLED
                if fill_status == TransactionStatus.EXECUTED
                else BrokerOrderStatus.PARTIALLY_FILLED
            ),
        )

        return await TradingExecutionService.reconcile_order(
            session=session,
            transaction_id=transaction.id,
            broker_order=snapshot,
            refresh_snapshot=refresh_snapshot,
        )
