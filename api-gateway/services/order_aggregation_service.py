"""
Account-scoped selective order aggregation for Smallcase execution.

Orders are aggregated only inside one user, one portfolio, one execution run,
one broker connection, one mode and one instrument/order specification. This
prevents customer-account pooling and keeps one ledger transaction aligned with
one broker order. Platform/omnibus aggregation is intentionally not inferred
from a broker alias and requires a separate approved account model.
"""
from __future__ import annotations

import logging
import os
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from brokers import OrderSide, OrderStatus as BrokerOrderStatus, OrderType as BrokerOrderType
from models import (
    ExecutionMode,
    ExecutionOrderStatus,
    Portfolio,
    PortfolioHolding,
    SmallcaseExecutionOrder,
    TransactionStatus,
    TransactionType,
    TradingTransaction,
    UserBrokerConnection,
    UserSmallcaseInvestment,
)
from services.broker_connection_service import BrokerConnectionService
from services.trade_execution_service import TradingExecutionService

logger = logging.getLogger(__name__)
ZERO = Decimal("0")


def _enum_value(value: Any) -> str:
    return str(getattr(value, "value", value)).lower()


class AggregatedOrder:
    """One broker order scoped to a single internal portfolio/account context."""

    def __init__(
        self,
        *,
        symbol: str,
        asset_id: uuid.UUID,
        side: OrderSide,
        broker_type: str,
        broker_connection_id: uuid.UUID,
        user_id: uuid.UUID,
        portfolio_id: uuid.UUID,
        execution_run_id: uuid.UUID,
        investment_id: uuid.UUID,
        execution_mode: str,
        order_type: BrokerOrderType,
        limit_price: Optional[Decimal],
    ):
        self.symbol = symbol
        self.asset_id = asset_id
        self.side = side
        self.broker_type = broker_type
        self.broker_connection_id = broker_connection_id
        self.user_id = user_id
        self.portfolio_id = portfolio_id
        self.execution_run_id = execution_run_id
        self.investment_id = investment_id
        self.execution_mode = execution_mode
        self.order_type = order_type
        self.limit_price = limit_price
        self.total_quantity = ZERO
        self.weighted_avg_price = ZERO
        self.user_orders: List[Dict[str, Any]] = []
        self.broker_order_id: Optional[str] = None
        self.broker_order_status: Optional[BrokerOrderStatus] = None
        self.broker_order: Any = None
        self.transaction: Optional[TradingTransaction] = None
        self.submission_error: Optional[str] = None
        self.created_at = datetime.now(timezone.utc)

    def add_user_order(
        self,
        order: SmallcaseExecutionOrder,
        quantity: Decimal,
        price: Decimal,
        investment: UserSmallcaseInvestment,
    ) -> None:
        self.user_orders.append({
            "order": order,
            "quantity": quantity,
            "price": price,
            "investment": investment,
            "proportion": ZERO,
        })
        self.recalculate()

    def recalculate(self) -> None:
        self.total_quantity = sum(
            (item["quantity"] for item in self.user_orders), ZERO
        )
        if self.total_quantity > ZERO:
            total_value = sum(
                (item["quantity"] * item["price"] for item in self.user_orders), ZERO
            )
            self.weighted_avg_price = total_value / self.total_quantity
            for item in self.user_orders:
                item["proportion"] = item["quantity"] / self.total_quantity
        else:
            self.weighted_avg_price = ZERO
            for item in self.user_orders:
                item["proportion"] = ZERO

    def get_order_summary(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "side": self.side.value,
            "broker_type": self.broker_type,
            "broker_connection_id": str(self.broker_connection_id),
            "execution_mode": self.execution_mode,
            "total_quantity": float(self.total_quantity),
            "reference_price": float(self.weighted_avg_price),
            "order_type": self.order_type.value,
            "user_order_count": len(self.user_orders),
            "broker_order_id": self.broker_order_id,
            "broker_order_status": _enum_value(self.broker_order_status) if self.broker_order_status else None,
            "created_at": self.created_at.isoformat(),
        }


class OrderAggregationService:
    """Account-isolated selective aggregation and broker execution."""

    @staticmethod
    async def aggregate_and_execute_orders(
        db: AsyncSession,
        orders: List[SmallcaseExecutionOrder],
        stock_lookup: Dict[Any, Dict[str, Any]],
        investments_by_user: Dict[uuid.UUID, UserSmallcaseInvestment],
    ) -> Dict[str, Any]:
        logger.info("[OrderAggregation] Evaluating %d Smallcase orders", len(orders))
        aggregated_orders = await OrderAggregationService._aggregate_orders_by_symbol(
            orders, stock_lookup, investments_by_user
        )
        execution_results = await OrderAggregationService._execute_aggregated_orders(
            db, aggregated_orders
        )
        await OrderAggregationService._update_individual_order_statuses(
            db, aggregated_orders
        )
        await OrderAggregationService._link_user_transactions(aggregated_orders)
        await db.flush()

        return {
            "aggregated_orders_count": len(aggregated_orders),
            "total_user_orders": len(orders),
            "execution_results": execution_results,
            "aggregation_summary": [item.get_order_summary() for item in aggregated_orders],
        }

    @staticmethod
    def _mark_failed(order: SmallcaseExecutionOrder, reason: str) -> None:
        order.status = ExecutionOrderStatus.FAILED
        order.details = {**(order.details or {}), "execution_error": reason}

    @staticmethod
    def _calculate_order_quantity_and_side(
        order: SmallcaseExecutionOrder,
        stock_info: Dict[str, Any],
        investment: UserSmallcaseInvestment,
        price_override: Optional[Decimal] = None,
    ) -> Tuple[Decimal, OrderSide]:
        weight_change = Decimal(str(order.weight_change or ZERO))
        if weight_change == ZERO:
            return ZERO, OrderSide.BUY

        base_value = Decimal(str(
            investment.current_value or investment.investment_amount or ZERO
        ))
        price = price_override or Decimal(str(stock_info.get("current_price") or ZERO))
        if base_value <= ZERO or price <= ZERO:
            return ZERO, OrderSide.BUY

        amount_change = (weight_change / Decimal("100")) * base_value
        quantity = abs(amount_change) / price
        return quantity, OrderSide.BUY if amount_change > ZERO else OrderSide.SELL

    @staticmethod
    async def _aggregate_orders_by_symbol(
        orders: List[SmallcaseExecutionOrder],
        stock_lookup: Dict[Any, Dict[str, Any]],
        investments_by_user: Dict[uuid.UUID, UserSmallcaseInvestment],
    ) -> List[AggregatedOrder]:
        groups: Dict[Tuple[Any, ...], AggregatedOrder] = {}

        for order in orders:
            if _enum_value(getattr(order, "status", ExecutionOrderStatus.PENDING)) != ExecutionOrderStatus.PENDING.value:
                logger.warning("[OrderAggregation] Skipping non-pending execution order %s", getattr(order, "id", None))
                continue

            execution_run = getattr(order, "execution_run", None)
            if execution_run is None:
                OrderAggregationService._mark_failed(order, "Execution run is missing")
                continue

            investment_id = getattr(execution_run, "investment_id", None)
            user_id = uuid.UUID(str(execution_run.user_id))
            investment = investments_by_user.get(investment_id) or investments_by_user.get(user_id)
            if investment is None:
                OrderAggregationService._mark_failed(order, "Investment could not be resolved")
                continue

            connection = getattr(investment, "broker_connection", None)
            if connection is None or not investment.broker_connection_id:
                OrderAggregationService._mark_failed(order, "A user-owned broker connection is required")
                continue

            connection_id = uuid.UUID(str(connection.id))
            run_connection_id = getattr(execution_run, "broker_connection_id", None)
            if run_connection_id and uuid.UUID(str(run_connection_id)) != connection_id:
                OrderAggregationService._mark_failed(order, "Execution run broker connection identity mismatch")
                continue
            if connection_id != uuid.UUID(str(investment.broker_connection_id)):
                OrderAggregationService._mark_failed(order, "Investment broker connection identity mismatch")
                continue
            if uuid.UUID(str(connection.user_id)) != user_id or uuid.UUID(str(investment.user_id)) != user_id:
                OrderAggregationService._mark_failed(order, "Broker connection ownership mismatch")
                continue
            if _enum_value(connection.status) != "active":
                OrderAggregationService._mark_failed(order, "Broker connection is not active")
                continue

            execution_mode = _enum_value(getattr(execution_run, "execution_mode", ExecutionMode.PAPER))
            if execution_mode not in {ExecutionMode.PAPER.value, ExecutionMode.LIVE.value}:
                OrderAggregationService._mark_failed(order, "Unsupported execution mode")
                continue
            expected_paper = execution_mode == ExecutionMode.PAPER.value
            if bool(connection.paper_trading) != expected_paper:
                OrderAggregationService._mark_failed(order, "Broker environment does not match execution mode")
                continue

            asset_id = getattr(order, "asset_id", None)
            if not asset_id:
                OrderAggregationService._mark_failed(order, "Instrument asset identifier is missing")
                continue
            asset_id = uuid.UUID(str(asset_id))
            stock_info = (
                stock_lookup.get((connection_id, asset_id))
                or stock_lookup.get(asset_id)
            )
            if not stock_info:
                OrderAggregationService._mark_failed(order, "A current instrument price is unavailable")
                continue

            lookup_symbol = str(stock_info.get("symbol") or "").strip().upper()
            provided_symbol = str(order.symbol or "").strip().upper()
            if not lookup_symbol or (provided_symbol and provided_symbol != lookup_symbol):
                OrderAggregationService._mark_failed(order, "Order symbol does not match the instrument composition")
                continue
            symbol = lookup_symbol
            price = Decimal(str(stock_info.get("current_price") or ZERO))
            if not symbol or price <= ZERO:
                OrderAggregationService._mark_failed(order, "A valid symbol and positive reference price are required")
                continue

            quantity, side = OrderAggregationService._calculate_order_quantity_and_side(
                order, stock_info, investment, price
            )
            if quantity <= ZERO:
                order.status = ExecutionOrderStatus.SIMULATED
                order.details = {**(order.details or {}), "note": "No positive quantity change"}
                continue

            details = order.details or {}
            try:
                order_type = BrokerOrderType(str(details.get("order_type", "market")).lower())
            except ValueError:
                OrderAggregationService._mark_failed(order, "Unsupported order type")
                continue
            if order_type.value not in {"market", "limit"}:
                OrderAggregationService._mark_failed(order, "Only market and limit orders are supported by the current order-intent schema")
                continue
            limit_price = None
            if order_type == BrokerOrderType.LIMIT:
                try:
                    limit_price = Decimal(str(details.get("limit_price")))
                except Exception:
                    limit_price = ZERO
                if limit_price <= ZERO:
                    OrderAggregationService._mark_failed(order, "Limit orders require a positive limit_price")
                    continue

            broker_type = str(connection.broker_type).lower()
            # All members of an aggregate must map to one account, owner,
            # portfolio, execution run, instrument and order specification.
            key = (
                symbol,
                asset_id,
                side,
                broker_type,
                connection_id,
                user_id,
                uuid.UUID(str(investment.portfolio_id)),
                uuid.UUID(str(execution_run.id)),
                uuid.UUID(str(investment.id)),
                execution_mode,
                order_type,
                limit_price,
            )
            if key not in groups:
                groups[key] = AggregatedOrder(
                    symbol=symbol,
                    asset_id=asset_id,
                    side=side,
                    broker_type=broker_type,
                    broker_connection_id=connection_id,
                    user_id=user_id,
                    portfolio_id=uuid.UUID(str(investment.portfolio_id)),
                    execution_run_id=uuid.UUID(str(execution_run.id)),
                    investment_id=uuid.UUID(str(investment.id)),
                    execution_mode=execution_mode,
                    order_type=order_type,
                    limit_price=limit_price,
                )
            groups[key].add_user_order(order, quantity, price, investment)

        return [group for group in groups.values() if group.total_quantity > ZERO]

    @staticmethod
    async def _get_master_broker_connection(
        db: AsyncSession,
        broker_type: str,
        broker_connection_id: uuid.UUID,
        user_id: uuid.UUID,
    ) -> Optional[UserBrokerConnection]:
        """Legacy-named helper: resolve the exact user-owned connection; never fall back."""
        result = await db.execute(
            select(UserBrokerConnection).where(
                UserBrokerConnection.id == broker_connection_id,
                UserBrokerConnection.user_id == user_id,
                UserBrokerConnection.broker_type == broker_type,
                UserBrokerConnection.status == "active",
            )
        )
        return result.scalar_one_or_none()

    @staticmethod
    async def _prepare_transaction(
        db: AsyncSession,
        aggregated_order: AggregatedOrder,
    ) -> Optional[TradingTransaction]:
        portfolio_result = await db.execute(
            select(Portfolio).where(
                Portfolio.id == aggregated_order.portfolio_id,
                Portfolio.user_id == aggregated_order.user_id,
            ).with_for_update().execution_options(populate_existing=True)
        )
        portfolio = portfolio_result.scalar_one_or_none()
        if portfolio is None:
            aggregated_order.submission_error = "Portfolio ownership could not be verified"
            return None
        if _enum_value(portfolio.trading_mode) != aggregated_order.execution_mode:
            aggregated_order.submission_error = "Portfolio trading mode does not match the order execution mode"
            return None

        reference_price = aggregated_order.limit_price or aggregated_order.weighted_avg_price
        estimated_notional = aggregated_order.total_quantity * reference_price

        reserved_cash = ZERO
        if aggregated_order.side == OrderSide.BUY:
            available_cash = Decimal(str(portfolio.cash_balance or ZERO))
            if available_cash < estimated_notional:
                aggregated_order.submission_error = "Insufficient portfolio cash balance"
                return None
            portfolio.cash_balance = available_cash - estimated_notional
            reserved_cash = estimated_notional
            transaction_type = TransactionType.BUY
        else:
            holding_result = await db.execute(
                select(PortfolioHolding).where(
                    PortfolioHolding.portfolio_id == aggregated_order.portfolio_id,
                    PortfolioHolding.asset_id == aggregated_order.asset_id,
                ).with_for_update().execution_options(populate_existing=True)
            )
            holding = holding_result.scalar_one_or_none()
            available_quantity = Decimal(str(holding.quantity or ZERO)) if holding else ZERO
            outstanding_result = await db.execute(
                select(func.coalesce(
                    func.sum(TradingTransaction.quantity - TradingTransaction.filled_quantity), ZERO
                )).where(
                    TradingTransaction.portfolio_id == aggregated_order.portfolio_id,
                    TradingTransaction.asset_id == aggregated_order.asset_id,
                    TradingTransaction.transaction_type == TransactionType.SELL,
                    TradingTransaction.status.in_([TransactionStatus.PENDING, TransactionStatus.PARTIAL]),
                )
            )
            outstanding_quantity = Decimal(str(outstanding_result.scalar_one() or ZERO))
            if available_quantity - outstanding_quantity < aggregated_order.total_quantity:
                aggregated_order.submission_error = "Insufficient unreserved portfolio holdings"
                return None
            transaction_type = TransactionType.SELL

        transaction = TradingTransaction(
            user_id=aggregated_order.user_id,
            portfolio_id=aggregated_order.portfolio_id,
            asset_id=aggregated_order.asset_id,
            broker_connection_id=aggregated_order.broker_connection_id,
            execution_run_id=aggregated_order.execution_run_id,
            transaction_type=transaction_type,
            quantity=aggregated_order.total_quantity,
            filled_quantity=ZERO,
            reserved_cash=reserved_cash,
            price_per_unit=reference_price,
            total_amount=estimated_notional,
            fees=ZERO,
            net_amount=estimated_notional,
            order_type=aggregated_order.order_type.value,
            status=TransactionStatus.PENDING,
            notes=f"Smallcase execution run {aggregated_order.execution_run_id}",
        )
        db.add(transaction)
        await db.commit()
        await db.refresh(transaction)
        aggregated_order.transaction = transaction
        return transaction

    @staticmethod
    async def _execute_aggregated_orders(
        db: AsyncSession,
        aggregated_orders: List[AggregatedOrder],
    ) -> Dict[str, Any]:
        results: Dict[str, Any] = {
            "successful_orders": 0,
            "submitted_orders": 0,
            "failed_orders": 0,
            "unknown_submission_orders": 0,
            "total_value_traded": ZERO,
            "order_details": [],
        }

        for aggregated_order in aggregated_orders:
            if (
                aggregated_order.execution_mode == ExecutionMode.LIVE.value
                and os.getenv("ENABLE_LIVE_TRADING", "false").lower() != "true"
            ):
                aggregated_order.broker_order_status = BrokerOrderStatus.REJECTED
                aggregated_order.submission_error = "Platform live-trading approval gate is disabled"
                results["failed_orders"] += 1
                continue

            connection = await OrderAggregationService._get_master_broker_connection(
                db,
                aggregated_order.broker_type,
                aggregated_order.broker_connection_id,
                aggregated_order.user_id,
            )
            if connection is None:
                aggregated_order.broker_order_status = BrokerOrderStatus.REJECTED
                aggregated_order.submission_error = "Exact user-owned broker connection was not found or is inactive"
                results["failed_orders"] += 1
                continue

            if bool(connection.paper_trading) != (aggregated_order.execution_mode == ExecutionMode.PAPER.value):
                aggregated_order.broker_order_status = BrokerOrderStatus.REJECTED
                aggregated_order.submission_error = "Broker environment does not match execution mode"
                results["failed_orders"] += 1
                continue

            try:
                broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
                quote = await broker.get_market_data(aggregated_order.symbol)
                quote = quote or {}
                quote_value = (
                    quote.get("last_price")
                    or quote.get("ask_price")
                    or quote.get("bid_price")
                    or quote.get("price")
                )
                if quote_value is None or Decimal(str(quote_value)) <= ZERO:
                    raise ValueError("Broker did not return a valid current market price")

                fresh_price = Decimal(str(quote_value))
                fractional_supported = bool(broker.supports_fractional_shares())
                for item in aggregated_order.user_orders:
                    quantity, side = OrderAggregationService._calculate_order_quantity_and_side(
                        item["order"],
                        {"current_price": fresh_price},
                        item["investment"],
                        fresh_price,
                    )
                    if side != aggregated_order.side:
                        raise ValueError("Order side changed while refreshing the execution quote")
                    if not fractional_supported:
                        quantity = quantity.to_integral_value(rounding=ROUND_DOWN)
                    item["quantity"] = quantity
                    item["price"] = fresh_price
                aggregated_order.recalculate()

                if aggregated_order.total_quantity <= ZERO:
                    aggregated_order.broker_order_status = BrokerOrderStatus.REJECTED
                    aggregated_order.submission_error = "Quantity is below the broker's supported trading increment"
                    results["failed_orders"] += 1
                    continue

                transaction = await OrderAggregationService._prepare_transaction(
                    db, aggregated_order
                )
                if transaction is None:
                    aggregated_order.broker_order_status = BrokerOrderStatus.REJECTED
                    results["failed_orders"] += 1
                    continue

                # The transaction and any buy-side cash reservation are durable
                # before crossing the broker boundary. Never retry after a
                # transport exception because the broker may already have accepted.
                await db.commit()
                try:
                    broker_order = await broker.place_order(
                        symbol=aggregated_order.symbol,
                        side=aggregated_order.side,
                        quantity=aggregated_order.total_quantity,
                        order_type=aggregated_order.order_type,
                        price=aggregated_order.limit_price,
                    )
                except Exception as exc:
                    transaction.notes = (
                        (transaction.notes or "")
                        + f" | SUBMISSION_OUTCOME_UNKNOWN: {type(exc).__name__}"
                    ).strip(" |")
                    aggregated_order.submission_error = (
                        "Broker submission outcome is unknown; automatic resubmission is prohibited"
                    )
                    aggregated_order.broker_order_status = BrokerOrderStatus.PENDING
                    await db.commit()
                    results["unknown_submission_orders"] += 1
                    results["order_details"].append({
                        "symbol": aggregated_order.symbol,
                        "side": aggregated_order.side.value,
                        "quantity": float(aggregated_order.total_quantity),
                        "status": "submission_unknown",
                        "transaction_id": str(transaction.id),
                        "error": aggregated_order.submission_error,
                    })
                    continue

                broker_order_id = getattr(broker_order, "order_id", None)
                if not broker_order_id:
                    transaction.notes = (
                        (transaction.notes or "")
                        + " | SUBMISSION_OUTCOME_UNKNOWN: broker response omitted order id"
                    ).strip(" |")
                    aggregated_order.submission_error = (
                        "Broker response omitted an order identifier; do not resubmit automatically"
                    )
                    aggregated_order.broker_order_status = BrokerOrderStatus.PENDING
                    await db.commit()
                    results["unknown_submission_orders"] += 1
                    results["order_details"].append({
                        "symbol": aggregated_order.symbol,
                        "side": aggregated_order.side.value,
                        "quantity": float(aggregated_order.total_quantity),
                        "status": "submission_unknown",
                        "transaction_id": str(transaction.id),
                        "error": aggregated_order.submission_error,
                    })
                    continue

                aggregated_order.broker_order = broker_order
                aggregated_order.broker_order_id = str(broker_order_id)
                aggregated_order.broker_order_status = broker_order.status
                transaction.broker_order_id = aggregated_order.broker_order_id
                transaction.external_transaction_id = aggregated_order.broker_order_id
                await db.commit()

                reported_filled = Decimal(str(
                    getattr(broker_order, "filled_quantity", ZERO) or ZERO
                ))
                status_value = _enum_value(aggregated_order.broker_order_status)
                if reported_filled > ZERO or status_value in {
                    "partially_filled", "cancelled", "canceled", "rejected", "expired"
                }:
                    try:
                        await TradingExecutionService.reconcile_order(
                            session=db,
                            transaction_id=transaction.id,
                            broker_order=broker_order,
                        )
                    except Exception as reconcile_exc:
                        # The broker order exists. Preserve it as submitted and
                        # do not fabricate a fill or retry the original request.
                        transaction.notes = (
                            (transaction.notes or "")
                            + f" | RECONCILIATION_REQUIRED: {type(reconcile_exc).__name__}"
                        ).strip(" |")
                        await db.commit()
                        aggregated_order.submission_error = (
                            f"Broker order accepted; fill reconciliation requires review: {reconcile_exc}"
                        )
                elif status_value == "filled":
                    aggregated_order.submission_error = (
                        "Broker reports FILLED without a confirmed filled quantity; manual reconciliation required"
                    )

                transaction_status = self._transaction_status(transaction)
                if transaction_status == TransactionStatus.EXECUTED.value:
                    results["successful_orders"] += 1
                    fill_price = getattr(broker_order, "average_fill_price", None)
                    if fill_price:
                        results["total_value_traded"] += reported_filled * Decimal(str(fill_price))
                elif transaction_status in {
                    TransactionStatus.FAILED.value, TransactionStatus.CANCELLED.value
                } and Decimal(str(getattr(transaction, "filled_quantity", ZERO) or ZERO)) <= ZERO:
                    results["failed_orders"] += 1
                else:
                    results["submitted_orders"] += 1

                results["order_details"].append({
                    "symbol": aggregated_order.symbol,
                    "side": aggregated_order.side.value,
                    "quantity": float(aggregated_order.total_quantity),
                    "broker_order_id": aggregated_order.broker_order_id,
                    "status": status_value,
                    "transaction_id": str(transaction.id),
                    "user_order_count": len(aggregated_order.user_orders),
                    "reconciliation_error": aggregated_order.submission_error,
                })

            except Exception as exc:
                logger.exception(
                    "[OrderAggregation] Account-scoped order failed for %s",
                    aggregated_order.symbol,
                )
                aggregated_order.submission_error = str(exc)
                if aggregated_order.transaction is not None:
                    # The transaction/reservation was committed before broker
                    # submission. Any later exception is outcome-uncertain.
                    aggregated_order.broker_order_status = BrokerOrderStatus.PENDING
                    aggregated_order.transaction.notes = (
                        (aggregated_order.transaction.notes or "")
                        + f" | EXECUTION_OUTCOME_UNKNOWN: {type(exc).__name__}"
                    ).strip(" |")
                    await db.commit()
                    results["unknown_submission_orders"] += 1
                    result_status = "reconciliation_required"
                else:
                    aggregated_order.broker_order_status = BrokerOrderStatus.REJECTED
                    results["failed_orders"] += 1
                    result_status = "rejected"
                results["order_details"].append({
                    "symbol": aggregated_order.symbol,
                    "side": aggregated_order.side.value,
                    "quantity": float(aggregated_order.total_quantity),
                    "status": result_status,
                    "transaction_id": str(aggregated_order.transaction.id) if aggregated_order.transaction else None,
                    "error": str(exc),
                })

        return results

    @staticmethod
    def _transaction_status(transaction: TradingTransaction) -> str:
        return _enum_value(getattr(transaction, "status", TransactionStatus.PENDING))

    @staticmethod
    async def _update_individual_order_statuses(
        db: AsyncSession,
        aggregated_orders: List[AggregatedOrder],
    ) -> None:
        for aggregated_order in aggregated_orders:
            transaction_status = (
                OrderAggregationService._transaction_status(aggregated_order.transaction)
                if aggregated_order.transaction is not None
                else TransactionStatus.FAILED.value
            )
            transaction_filled = Decimal(str(
                getattr(aggregated_order.transaction, "filled_quantity", ZERO) or ZERO
            )) if aggregated_order.transaction is not None else ZERO
            if transaction_status == TransactionStatus.EXECUTED.value:
                individual_status = ExecutionOrderStatus.COMPLETED
            elif transaction_status in {
                TransactionStatus.PENDING.value, TransactionStatus.PARTIAL.value
            } or transaction_filled > ZERO or (
                aggregated_order.submission_error
                and aggregated_order.transaction is not None
            ):
                individual_status = ExecutionOrderStatus.SUBMITTED
            else:
                individual_status = ExecutionOrderStatus.FAILED

            for item in aggregated_order.user_orders:
                order = item["order"]
                order.status = individual_status
                order.broker_order_id = aggregated_order.broker_order_id
                order.details = {
                    **(order.details or {}),
                    "aggregated_order_id": aggregated_order.broker_order_id,
                    "user_quantity": str(item["quantity"]),
                    "user_proportion": str(item["proportion"]),
                    "total_aggregated_quantity": str(aggregated_order.total_quantity),
                    "broker_connection_id": str(aggregated_order.broker_connection_id),
                    "execution_mode": aggregated_order.execution_mode,
                    "broker_order_status": status_value,
                    "transaction_id": str(aggregated_order.transaction.id) if aggregated_order.transaction else None,
                    "filled_quantity": str(getattr(aggregated_order.transaction, "filled_quantity", ZERO) or ZERO) if aggregated_order.transaction else "0",
                    "execution_error": aggregated_order.submission_error,
                }

    @staticmethod
    async def _link_user_transactions(
        aggregated_orders: List[AggregatedOrder],
    ) -> None:
        """The aggregate has one ledger transaction because it has one portfolio/run."""
        for aggregated_order in aggregated_orders:
            if aggregated_order.transaction is None:
                continue
            for item in aggregated_order.user_orders:
                order = item["order"]
                order.details = {
                    **(order.details or {}),
                    "transaction_id": str(aggregated_order.transaction.id),
                }
