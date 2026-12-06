"""
Durable time-window trade queue.

Claims use PostgreSQL row locks with SKIP LOCKED. A worker lease that expires
is moved to reconciliation_required, never automatically re-queued: a worker
may have reached the broker before crashing and blind retry could duplicate a
real order. Market prices are fetched from the selected user's broker session;
no synthetic/default price is ever used.
"""
from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Optional

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from models import (
    Asset,
    ExecutionMode,
    ExecutionOrderStatus,
    SmallcaseExecutionOrder,
    TradingTransaction,
    TransactionStatus,
    UserSmallcaseInvestment,
)
from services.broker_connection_service import BrokerConnectionService
from services.order_aggregation_service import OrderAggregationService
from services.trade_execution_service import TradingExecutionService

logger = logging.getLogger(__name__)
ZERO = Decimal("0")


class QueuedOrderStatus(str, Enum):
    QUEUED = "queued"
    BATCHED = "batched"
    EXECUTING = "executing"
    SUBMITTED = "submitted"
    PARTIALLY_FILLED = "partially_filled"
    PARTIALLY_FILLED_TERMINAL = "partially_filled_terminal"
    EXECUTED = "executed"
    FAILED = "failed"
    SKIPPED = "skipped"
    RECONCILIATION_REQUIRED = "reconciliation_required"
    CANCELLED = "cancelled"


class TradeQueueService:
    """Reliable queue claiming, execution hand-off and stale-worker recovery."""

    batch_interval_seconds = 300
    max_batch_size = 100
    worker_lease_seconds = 180

    @staticmethod
    def _enum_value(value: Any) -> str:
        return str(getattr(value, "value", value)).lower()

    @staticmethod
    def _get_next_batch_window() -> datetime:
        now = datetime.now(timezone.utc)
        next_interval = ((now.minute // 5) + 1) * 5
        if next_interval >= 60:
            return now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        return now.replace(minute=next_interval, second=0, microsecond=0)

    @staticmethod
    async def queue_order(
        db: AsyncSession,
        execution_order: SmallcaseExecutionOrder,
        priority: str = "normal",
        execution_window: Optional[datetime] = None,
    ) -> str:
        """Persist an order with its exact owning account and execution mode."""
        priority = str(priority).lower()
        if priority not in {"high", "normal", "low"}:
            raise ValueError("Queue priority must be high, normal or low")

        run = getattr(execution_order, "execution_run", None)
        if run is None:
            raise ValueError("Execution order has no persisted execution run")
        if execution_window is None:
            execution_window = TradeQueueService._get_next_batch_window()
        elif execution_window.tzinfo is None:
            raise ValueError("Execution window must include a timezone")

        investment_result = await db.execute(
            select(UserSmallcaseInvestment)
            .options(selectinload(UserSmallcaseInvestment.broker_connection))
            .where(
                UserSmallcaseInvestment.id == run.investment_id,
                UserSmallcaseInvestment.user_id == run.user_id,
            )
        )
        investment = investment_result.scalar_one_or_none()
        if investment is None:
            raise ValueError("Execution investment ownership could not be verified")

        connection = investment.broker_connection
        if connection is None or not investment.broker_connection_id:
            raise ValueError("A user-owned broker connection is required to queue this order")
        if str(connection.id) != str(investment.broker_connection_id):
            raise ValueError("Investment broker connection identity mismatch")
        if str(connection.user_id) != str(run.user_id) or connection.status != "active":
            raise ValueError("Broker connection is not active and owned by the execution user")

        execution_mode = TradeQueueService._enum_value(run.execution_mode or ExecutionMode.PAPER)
        if execution_mode not in {ExecutionMode.PAPER.value, ExecutionMode.LIVE.value}:
            raise ValueError("Unsupported execution mode")
        if execution_mode == ExecutionMode.LIVE.value and os.getenv("ENABLE_LIVE_TRADING", "false").lower() != "true":
            raise ValueError("Platform live-trading approval gate is disabled")
        if bool(connection.paper_trading) != (execution_mode == ExecutionMode.PAPER.value):
            raise ValueError("Broker environment does not match execution mode")

        if not execution_order.asset_id:
            raise ValueError("An instrument asset identifier is required")
        asset_result = await db.execute(
            select(Asset).where(
                Asset.id == execution_order.asset_id,
                Asset.is_active.is_(True),
            )
        )
        asset = asset_result.scalar_one_or_none()
        if asset is None:
            raise ValueError("Instrument is missing or inactive")
        symbol = str(execution_order.symbol or asset.symbol).strip().upper()
        if symbol != str(asset.symbol).strip().upper():
            raise ValueError("Execution order symbol does not match the selected asset")

        weight_change = Decimal(str(execution_order.weight_change or ZERO))
        if weight_change == ZERO:
            raise ValueError("Zero weight-change orders should not be queued")

        now = datetime.now(timezone.utc)
        execution_order_uuid = uuid.UUID(str(execution_order.id))

        # Serialize enqueue attempts for this execution order even when an
        # earlier legacy row is quarantined and therefore outside the active
        # partial unique index.
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:execution_order_id, 0))"),
            {"execution_order_id": str(execution_order_uuid)},
        )
        existing_result = await db.execute(
            text("""
                SELECT id, status
                FROM trade_queue
                WHERE execution_order_id = CAST(:execution_order_id AS uuid)
                ORDER BY queued_at DESC, id DESC
                LIMIT 1
            """),
            {"execution_order_id": execution_order_uuid},
        )
        existing_row = existing_result.first()
        if existing_row is not None:
            inserted_id = existing_row.id
            existing_status = str(existing_row.status)
            if existing_status not in {
                QueuedOrderStatus.QUEUED.value,
                QueuedOrderStatus.BATCHED.value,
                QueuedOrderStatus.EXECUTING.value,
                QueuedOrderStatus.SUBMITTED.value,
                QueuedOrderStatus.PARTIALLY_FILLED.value,
            }:
                raise ValueError("This execution order already has a terminal or quarantined queue record and cannot be re-queued")
            execution_order.status = (
                ExecutionOrderStatus.PENDING
                if existing_status in {QueuedOrderStatus.QUEUED.value, QueuedOrderStatus.BATCHED.value}
                else ExecutionOrderStatus.SUBMITTED
            )
            execution_order.details = {
                **(execution_order.details or {}),
                "queue_id": str(inserted_id),
                "execution_mode": execution_mode,
                "broker_connection_id": str(connection.id),
            }
            await db.flush()
            return str(inserted_id)

        queue_id = uuid.uuid4()
        metadata = {
            **(execution_order.details or {}),
            "queue_semantics": "weight_change_percent",
            "broker_connection_id": str(connection.id),
            "execution_mode": execution_mode,
        }
        result = await db.execute(
            text("""
                INSERT INTO trade_queue (
                    id, execution_order_id, user_id, execution_run_id,
                    investment_id, broker_connection_id, asset_id, symbol,
                    side, quantity, weight_change, priority, status, queued_at,
                    scheduled_execution_at, broker_type, execution_mode,
                    order_type, metadata
                ) VALUES (
                    :id, :execution_order_id, :user_id, :execution_run_id,
                    :investment_id, :broker_connection_id, :asset_id, :symbol,
                    :side, NULL, :weight_change, :priority, :status, :queued_at,
                    :scheduled_execution_at, :broker_type, :execution_mode,
                    :order_type, CAST(:metadata AS jsonb)
                )
                ON CONFLICT (execution_order_id)
                WHERE status IN ('queued', 'batched', 'executing', 'submitted', 'partially_filled')
                DO NOTHING
                RETURNING id
            """),
            {
                "id": queue_id,
                "execution_order_id": execution_order_uuid,
                "user_id": uuid.UUID(str(run.user_id)),
                "execution_run_id": uuid.UUID(str(run.id)),
                "investment_id": uuid.UUID(str(investment.id)),
                "broker_connection_id": uuid.UUID(str(connection.id)),
                "asset_id": uuid.UUID(str(asset.id)),
                "symbol": symbol,
                "side": "buy" if weight_change > ZERO else "sell",
                "weight_change": str(weight_change),
                "priority": priority,
                "status": QueuedOrderStatus.QUEUED.value,
                "queued_at": now,
                "scheduled_execution_at": execution_window,
                "broker_type": connection.broker_type,
                "execution_mode": execution_mode,
                "order_type": str((execution_order.details or {}).get("order_type", "market")).lower(),
                "metadata": json.dumps(metadata, default=str),
            },
        )

        inserted_id = result.scalar_one_or_none()
        existing_status = QueuedOrderStatus.QUEUED.value
        if inserted_id is None:
            # The partial unique index protects against an enqueue writer that
            # does not take the advisory lock. Re-read and fail closed.
            existing_result = await db.execute(
                text("""
                    SELECT id, status
                    FROM trade_queue
                    WHERE execution_order_id = CAST(:execution_order_id AS uuid)
                    ORDER BY queued_at DESC, id DESC
                    LIMIT 1
                """),
                {"execution_order_id": execution_order_uuid},
            )
            existing_row = existing_result.first()
            if existing_row is None:
                raise RuntimeError("Queue insert conflicted but no existing queue row was found")
            existing_status = str(existing_row.status)
            if existing_status not in {
                QueuedOrderStatus.QUEUED.value,
                QueuedOrderStatus.BATCHED.value,
                QueuedOrderStatus.EXECUTING.value,
                QueuedOrderStatus.SUBMITTED.value,
                QueuedOrderStatus.PARTIALLY_FILLED.value,
            }:
                raise ValueError("A quarantined or terminal queue record prevents resubmission")
            inserted_id = existing_row.id
        execution_order.status = (
            ExecutionOrderStatus.PENDING
            if existing_status in {QueuedOrderStatus.QUEUED.value, QueuedOrderStatus.BATCHED.value}
            else ExecutionOrderStatus.SUBMITTED
        )
        execution_order.details = {
            **(execution_order.details or {}),
            "queue_id": str(inserted_id),
            "queued_at": now.isoformat(),
            "execution_mode": execution_mode,
            "broker_connection_id": str(connection.id),
        }
        await db.flush()
        return str(inserted_id)

    @staticmethod
    async def recover_stale_orders(
        db: AsyncSession,
        stale_after_seconds: int = worker_lease_seconds,
    ) -> int:
        """Quarantine expired worker leases; never retry a potentially submitted order."""
        now = datetime.now(timezone.utc)
        stale_before = now - timedelta(seconds=stale_after_seconds)
        result = await db.execute(
            text("""
                UPDATE trade_queue
                SET status = :reconciliation_required,
                    error_message = COALESCE(
                        error_message,
                        'Worker lease expired. Broker submission may have occurred; automatic retry disabled.'
                    ),
                    execution_completed_at = :now,
                    lease_expires_at = NULL
                WHERE status = :executing
                  AND COALESCE(lease_expires_at, execution_started_at) < :stale_before
            """),
            {
                "reconciliation_required": QueuedOrderStatus.RECONCILIATION_REQUIRED.value,
                "executing": QueuedOrderStatus.EXECUTING.value,
                "now": now,
                "stale_before": stale_before,
            },
        )
        return int(result.rowcount or 0)

    @staticmethod
    async def _claim_ready_orders(
        db: AsyncSession,
        now: datetime,
        limit: int,
    ) -> tuple[str, List[Any]]:
        """Atomically claim due rows from one worker without overlapping peers."""
        batch_uuid = uuid.uuid4()
        batch_id = str(batch_uuid)
        lease_until = now + timedelta(seconds=TradeQueueService.worker_lease_seconds)
        result = await db.execute(
            text("""
                WITH candidates AS (
                    SELECT id
                    FROM trade_queue
                    WHERE status = :queued
                      AND scheduled_execution_at <= :now
                    ORDER BY
                        CASE priority
                            WHEN 'high' THEN 0
                            WHEN 'normal' THEN 1
                            ELSE 2
                        END,
                        queued_at ASC,
                        id ASC
                    LIMIT :limit
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE trade_queue AS q
                SET status = :executing,
                    batch_id = CAST(:batch_id AS uuid),
                    execution_started_at = :now,
                    lease_expires_at = :lease_until,
                    last_attempt_at = :now,
                    attempt_count = COALESCE(q.attempt_count, 0) + 1
                FROM candidates
                WHERE q.id = candidates.id
                RETURNING q.*
            """),
            {
                "queued": QueuedOrderStatus.QUEUED.value,
                "executing": QueuedOrderStatus.EXECUTING.value,
                "batch_id": batch_uuid,
                "now": now,
                "lease_until": lease_until,
                "limit": limit,
            },
        )
        claimed = list(result.mappings().all())
        # Commit the lease before any broker network call. A crashed worker's
        # claim is visible to stale-lease recovery and cannot be double-claimed.
        await db.commit()
        return batch_id, claimed

    @staticmethod
    async def process_queued_orders(db: AsyncSession) -> Dict[str, Any]:
        logger.info("[TradeQueue] Recovering stale claims and claiming due orders")
        now = datetime.now(timezone.utc)
        reconciled_count = await TradeQueueService.reconcile_submitted_orders(db)
        stale_count = await TradeQueueService.recover_stale_orders(db)
        await db.commit()

        batch_id, claimed = await TradeQueueService._claim_ready_orders(
            db, now, TradeQueueService.max_batch_size
        )
        if not claimed:
            return {
                "processed_batches": 0,
                "total_orders": 0,
                "stale_orders_quarantined": stale_count,
                "orders_reconciled": reconciled_count,
                "execution_time": now.isoformat(),
            }

        try:
            batch_result = await TradeQueueService._execute_batch(db, batch_id, claimed)
            await db.commit()
            return {
                "processed_batches": 1,
                "total_orders": len(claimed),
                "stale_orders_quarantined": stale_count,
                "orders_reconciled": reconciled_count,
                "batch_result": batch_result,
                "execution_time": now.isoformat(),
            }
        except Exception as exc:
            logger.exception("[TradeQueue] Batch %s failed after claim", batch_id)
            # Clear an aborted ORM transaction before writing the quarantine
            # state. The claim itself was committed before broker I/O.
            await db.rollback()
            ids = [str(row["id"]) for row in claimed]
            await db.execute(
                text("""
                    UPDATE trade_queue
                    SET status = :status,
                        error_message = :error,
                        execution_completed_at = :now,
                        lease_expires_at = NULL
                    WHERE id = ANY(CAST(:ids AS uuid[]))
                      AND status = :executing
                      AND batch_id = CAST(:batch_id AS uuid)
                """),
                {
                    "status": QueuedOrderStatus.RECONCILIATION_REQUIRED.value,
                    "error": f"Batch failed; automatic retry disabled: {type(exc).__name__}: {exc}",
                    "now": datetime.now(timezone.utc),
                    "ids": [uuid.UUID(value) for value in ids],
                    "executing": QueuedOrderStatus.EXECUTING.value,
                    "batch_id": batch_id,
                },
            )
            await db.commit()
            return {
                "processed_batches": 0,
                "total_orders": len(claimed),
                "stale_orders_quarantined": stale_count,
                "error": "Batch moved to reconciliation_required; it was not retried.",
            }

    @staticmethod
    async def _execute_batch(
        db: AsyncSession,
        batch_id: str,
        batch_orders: List[Any],
    ) -> Dict[str, Any]:
        order_ids = [uuid.UUID(str(row["execution_order_id"])) for row in batch_orders]
        queue_by_order_id = {
            str(row["execution_order_id"]): row for row in batch_orders
        }

        result = await db.execute(
            select(SmallcaseExecutionOrder)
            .options(selectinload(SmallcaseExecutionOrder.execution_run))
            .where(SmallcaseExecutionOrder.id.in_(order_ids))
        )
        execution_orders = list(result.scalars().all())

        investment_ids = {
            uuid.UUID(str(order.execution_run.investment_id))
            for order in execution_orders
            if order.execution_run is not None
        }
        investment_result = await db.execute(
            select(UserSmallcaseInvestment)
            .options(selectinload(UserSmallcaseInvestment.broker_connection))
            .where(UserSmallcaseInvestment.id.in_(investment_ids))
        )
        investments = list(investment_result.scalars().all())
        investments_by_id = {investment.id: investment for investment in investments}

        stock_lookup: Dict[Any, Dict[str, Any]] = {}
        valid_orders: List[SmallcaseExecutionOrder] = []
        failures: Dict[str, str] = {}

        for order in execution_orders:
            run = order.execution_run
            queue_row = queue_by_order_id.get(str(order.id))
            if run is None or queue_row is None:
                failures[str(order.id)] = "Queue-to-execution-order link is invalid"
                continue
            if (
                str(queue_row["user_id"]) != str(run.user_id)
                or str(queue_row["execution_run_id"]) != str(run.id)
                or str(queue_row["investment_id"]) != str(run.investment_id)
            ):
                failures[str(order.id)] = "Queue ownership or execution-run identity mismatch"
                continue
            investment = investments_by_id.get(run.investment_id)
            if investment is None or str(investment.user_id) != str(run.user_id):
                failures[str(order.id)] = "Investment owner could not be verified"
                continue
            connection = investment.broker_connection
            if (
                connection is None
                or str(connection.id) != str(queue_row["broker_connection_id"])
                or str(connection.user_id) != str(run.user_id)
                or connection.status != "active"
            ):
                failures[str(order.id)] = "Queue broker account does not match the investment owner"
                continue

            expected_mode = TradeQueueService._enum_value(run.execution_mode)
            if str(queue_row["execution_mode"]).lower() != expected_mode:
                failures[str(order.id)] = "Queue execution mode does not match the persisted execution run"
                continue
            if str(queue_row["broker_type"]).lower() != str(connection.broker_type).lower():
                failures[str(order.id)] = "Queue broker type does not match the selected broker connection"
                continue
            if str(queue_row["asset_id"]) != str(order.asset_id):
                failures[str(order.id)] = "Queue instrument does not match the execution order"
                continue
            if str(queue_row["symbol"]).upper() != str(order.symbol or "").upper():
                failures[str(order.id)] = "Queue symbol does not match the execution order"
                continue
            asset_result = await db.execute(
                select(Asset).where(
                    Asset.id == order.asset_id,
                    Asset.is_active.is_(True),
                )
            )
            asset = asset_result.scalar_one_or_none()
            if asset is None or str(asset.symbol).upper() != str(queue_row["symbol"]).upper():
                failures[str(order.id)] = "Instrument is missing, inactive or no longer matches the queue symbol"
                continue
            if expected_mode not in {ExecutionMode.PAPER.value, ExecutionMode.LIVE.value}:
                failures[str(order.id)] = "Unsupported execution mode"
                continue
            if expected_mode == ExecutionMode.LIVE.value and os.getenv("ENABLE_LIVE_TRADING", "false").lower() != "true":
                failures[str(order.id)] = "Platform live-trading approval gate is disabled"
                continue
            if bool(connection.paper_trading) != (expected_mode == ExecutionMode.PAPER.value):
                failures[str(order.id)] = "Broker environment does not match queued execution mode"
                continue

            try:
                broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
                quote = await broker.get_market_data(str(order.symbol or queue_row["symbol"]))
                quote = quote or {}
                value = (
                    quote.get("last_price")
                    or quote.get("ask_price")
                    or quote.get("bid_price")
                    or quote.get("price")
                )
                if value is None or Decimal(str(value)) <= ZERO:
                    raise ValueError("Broker quote is unavailable or invalid")
                asset_id = uuid.UUID(str(order.asset_id))
                stock_lookup[(uuid.UUID(str(connection.id)), asset_id)] = {
                    "symbol": str(order.symbol or queue_row["symbol"]).upper(),
                    "current_price": Decimal(str(value)),
                    "asset_id": str(asset_id),
                }
                valid_orders.append(order)
            except Exception as exc:
                failures[str(order.id)] = f"Quote preparation failed: {exc}"

        for order_id, reason in failures.items():
            await db.execute(
                text("""
                    UPDATE trade_queue
                    SET status = :failed, error_message = :error,
                        execution_completed_at = :now, lease_expires_at = NULL
                    WHERE execution_order_id = CAST(:execution_order_id AS uuid)
                      AND status = :executing
                      AND batch_id = CAST(:batch_id AS uuid)
                """),
                {
                    "failed": QueuedOrderStatus.FAILED.value,
                    "error": reason,
                    "now": datetime.now(timezone.utc),
                    "execution_order_id": order_id,
                    "executing": QueuedOrderStatus.EXECUTING.value,
                    "batch_id": batch_id,
                },
            )
            matching = next((item for item in execution_orders if str(item.id) == order_id), None)
            if matching is not None:
                matching.status = ExecutionOrderStatus.FAILED
                matching.details = {**(matching.details or {}), "execution_error": reason}

        if not valid_orders:
            await db.flush()
            return {"success": False, "failed_orders": len(failures), "error": "No queue rows had a valid account and broker quote"}

        aggregation_result = await OrderAggregationService.aggregate_and_execute_orders(
            db,
            valid_orders,
            stock_lookup,
            investments_by_id,
        )

        outcome_by_order_id: Dict[str, Dict[str, Any]] = {}
        for detail in aggregation_result.get("aggregation_summary", []):
            broker_id = detail.get("broker_order_id")
            state = detail.get("broker_order_status")
            for order in valid_orders:
                if order.broker_order_id and str(order.broker_order_id) == str(broker_id):
                    outcome_by_order_id[str(order.id)] = {
                        "broker_order_id": broker_id,
                        "broker_order_status": state,
                    }

        for order in valid_orders:
            state = TradeQueueService._enum_value(order.status)
            details = order.details or {}
            broker_state = TradeQueueService._enum_value(details.get("broker_order_status", state))
            if state == ExecutionOrderStatus.COMPLETED.value:
                queue_status = QueuedOrderStatus.EXECUTED.value
            elif state == ExecutionOrderStatus.SIMULATED.value:
                queue_status = QueuedOrderStatus.SKIPPED.value
            elif (
                state == ExecutionOrderStatus.SUBMITTED.value
                and not order.broker_order_id
                and details.get("execution_error")
            ):
                queue_status = QueuedOrderStatus.RECONCILIATION_REQUIRED.value
            elif (
                state == ExecutionOrderStatus.SUBMITTED.value
                and Decimal(str(details.get("filled_quantity") or ZERO)) > ZERO
                and broker_state in {"cancelled", "canceled", "rejected", "expired", "filled"}
            ):
                queue_status = QueuedOrderStatus.PARTIALLY_FILLED_TERMINAL.value
            elif (
                state == ExecutionOrderStatus.SUBMITTED.value
                and (
                    broker_state == "partially_filled"
                    or Decimal(str(details.get("filled_quantity") or ZERO)) > ZERO
                )
            ):
                queue_status = QueuedOrderStatus.PARTIALLY_FILLED.value
            elif state == ExecutionOrderStatus.SUBMITTED.value:
                queue_status = QueuedOrderStatus.SUBMITTED.value
            else:
                queue_status = QueuedOrderStatus.FAILED.value

            await db.execute(
                text("""
                    UPDATE trade_queue
                    SET status = :status,
                        broker_order_id = :broker_order_id,
                        execution_payload = CAST(:execution_result AS jsonb),
                        error_message = :error,
                        execution_completed_at = CASE WHEN :terminal THEN :now ELSE NULL END,
                        lease_expires_at = NULL
                    WHERE execution_order_id = CAST(:execution_order_id AS uuid)
                      AND status = :executing
                      AND batch_id = CAST(:batch_id AS uuid)
                """),
                {
                    "status": queue_status,
                    "broker_order_id": order.broker_order_id,
                    "execution_result": json.dumps({
                        "execution_order_id": str(order.id),
                        "broker_order_id": order.broker_order_id,
                        "execution_order_status": state,
                        "broker_order_status": broker_state,
                        "transaction_id": details.get("transaction_id"),
                        "details": details,
                    }, default=str),
                    "error": details.get("execution_error"),
                    "now": datetime.now(timezone.utc),
                    "terminal": queue_status in {QueuedOrderStatus.EXECUTED.value, QueuedOrderStatus.FAILED.value, QueuedOrderStatus.SKIPPED.value, QueuedOrderStatus.PARTIALLY_FILLED_TERMINAL.value},
                    "execution_order_id": uuid.UUID(str(order.id)),
                    "executing": QueuedOrderStatus.EXECUTING.value,
                    "batch_id": batch_id,
                },
            )

        await db.flush()
        return {
            "success": True,
            "batch_id": batch_id,
            "aggregation_result": aggregation_result,
            "failed_quote_or_account_checks": failures,
        }


    @staticmethod
    async def reconcile_submitted_orders(
        db: AsyncSession,
        limit: int = 100,
    ) -> int:
        """Poll broker states for accepted queue orders and apply cumulative fills."""
        result = await db.execute(
            text("""
                SELECT
                    q.id AS queue_id,
                    q.execution_order_id,
                    q.user_id,
                    q.broker_connection_id,
                    q.broker_order_id,
                    q.status AS queue_status,
                    q.execution_payload AS execution_result,
                    o.details AS order_details
                FROM trade_queue q
                JOIN smallcase_execution_orders o
                  ON o.id = q.execution_order_id
                WHERE q.status IN (:submitted, :partially_filled)
                  AND q.broker_order_id IS NOT NULL
                  AND q.broker_connection_id IS NOT NULL
                ORDER BY q.last_attempt_at ASC NULLS FIRST, q.queued_at ASC
                LIMIT :limit
            """),
            {
                "submitted": QueuedOrderStatus.SUBMITTED.value,
                "partially_filled": QueuedOrderStatus.PARTIALLY_FILLED.value,
                "limit": limit,
            },
        )
        rows = list(result.mappings().all())
        reconciled = 0

        for row in rows:
            execution_result = row.get("execution_result") or {}
            order_details = row.get("order_details") or {}
            transaction_id = (
                execution_result.get("transaction_id")
                or (execution_result.get("details") or {}).get("transaction_id")
                or order_details.get("transaction_id")
            )
            try:
                if not transaction_id:
                    raise ValueError("Queue row has no linked ledger transaction")
                transaction_result = await db.execute(
                    select(TradingTransaction).where(
                        TradingTransaction.id == uuid.UUID(str(transaction_id)),
                        TradingTransaction.user_id == uuid.UUID(str(row["user_id"])),
                        TradingTransaction.broker_connection_id == uuid.UUID(str(row["broker_connection_id"])),
                        TradingTransaction.broker_order_id == str(row["broker_order_id"]),
                    )
                )
                transaction = transaction_result.scalar_one_or_none()
                if transaction is None:
                    raise ValueError("Matching user-owned broker transaction was not found")

                connection_result = await db.execute(
                    text("""
                        SELECT id, user_id, broker_type, alias, api_key, api_secret,
                               credentials, paper_trading, status, connection_metadata
                        FROM user_broker_connections
                        WHERE id = CAST(:connection_id AS uuid)
                          AND user_id = CAST(:user_id AS uuid)
                          AND status = 'active'
                    """),
                    {
                        "connection_id": str(row["broker_connection_id"]),
                        "user_id": str(row["user_id"]),
                    },
                )
                connection_row = connection_result.mappings().first()
                if connection_row is None:
                    raise ValueError("User-owned active broker connection is unavailable")

                from models import UserBrokerConnection
                connection = UserBrokerConnection(**dict(connection_row))
                broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
                broker_order = await broker.get_order_status(str(row["broker_order_id"]))
                transaction = await TradingExecutionService.reconcile_order(
                    session=db,
                    transaction_id=transaction.id,
                    broker_order=broker_order,
                )

                filled_quantity = Decimal(str(transaction.filled_quantity or ZERO))
                tx_status = TradeQueueService._enum_value(transaction.status)
                if tx_status == TransactionStatus.EXECUTED.value:
                    queue_status = QueuedOrderStatus.EXECUTED
                    execution_order_status = ExecutionOrderStatus.COMPLETED
                elif tx_status in {
                    TransactionStatus.FAILED.value,
                    TransactionStatus.CANCELLED.value,
                } and filled_quantity <= ZERO:
                    queue_status = QueuedOrderStatus.FAILED
                    execution_order_status = ExecutionOrderStatus.FAILED
                elif (
                    filled_quantity > ZERO
                    and TradeQueueService._enum_value(broker_order.status)
                    in {"cancelled", "canceled", "rejected", "expired"}
                ):
                    queue_status = QueuedOrderStatus.PARTIALLY_FILLED_TERMINAL
                    execution_order_status = ExecutionOrderStatus.SUBMITTED
                elif filled_quantity > ZERO or tx_status == TransactionStatus.PARTIAL.value:
                    queue_status = QueuedOrderStatus.PARTIALLY_FILLED
                    execution_order_status = ExecutionOrderStatus.SUBMITTED
                else:
                    queue_status = QueuedOrderStatus.SUBMITTED
                    execution_order_status = ExecutionOrderStatus.SUBMITTED

                update_result = await db.execute(
                    text("""
                        UPDATE trade_queue
                        SET status = :status,
                            last_attempt_at = :now,
                            lease_expires_at = NULL,
                            execution_completed_at = CASE
                                WHEN :terminal THEN :now
                                ELSE NULL
                            END,
                            execution_result = CAST(:execution_result AS jsonb),
                            error_message = NULL
                        WHERE id = CAST(:queue_id AS uuid)
                          AND status IN (:submitted, :partially_filled)
                    """),
                    {
                        "status": queue_status.value,
                        "now": datetime.now(timezone.utc),
                        "terminal": queue_status in {
                            QueuedOrderStatus.EXECUTED,
                            QueuedOrderStatus.FAILED,
                            QueuedOrderStatus.PARTIALLY_FILLED_TERMINAL,
                        },
                        "execution_result": json.dumps({
                            "transaction_id": str(transaction.id),
                            "broker_order_id": str(transaction.broker_order_id),
                            "transaction_status": tx_status,
                            "filled_quantity": str(filled_quantity),
                            "average_fill_price": (
                                str(transaction.average_fill_price)
                                if transaction.average_fill_price is not None else None
                            ),
                        }),
                        "queue_id": str(row["queue_id"]),
                        "submitted": QueuedOrderStatus.SUBMITTED.value,
                        "partially_filled": QueuedOrderStatus.PARTIALLY_FILLED.value,
                    },
                )
                if int(update_result.rowcount or 0) > 0:
                    order_result = await db.execute(
                        select(SmallcaseExecutionOrder).where(
                            SmallcaseExecutionOrder.id == uuid.UUID(str(row["execution_order_id"]))
                        )
                    )
                    execution_order = order_result.scalar_one_or_none()
                    if execution_order is not None:
                        execution_order.status = execution_order_status
                        execution_order.details = {
                            **(execution_order.details or {}),
                            "broker_order_status": TradeQueueService._enum_value(broker_order.status),
                            "filled_quantity": str(filled_quantity),
                            "transaction_id": str(transaction.id),
                        }
                    reconciled += 1

            except Exception as exc:
                # A transient poll failure must not cause another broker
                # submission. Keep the existing submitted/partial state and
                # record the diagnostic for the next scheduled reconciliation.
                logger.exception(
                    "[TradeQueue] Broker reconciliation failed for queue row %s",
                    row.get("queue_id"),
                )
                await db.execute(
                    text("""
                        UPDATE trade_queue
                        SET last_attempt_at = :now,
                            error_message = :error
                        WHERE id = CAST(:queue_id AS uuid)
                          AND status IN (:submitted, :partially_filled)
                    """),
                    {
                        "now": datetime.now(timezone.utc),
                        "error": f"Reconciliation poll failed: {type(exc).__name__}: {exc}",
                        "queue_id": str(row["queue_id"]),
                        "submitted": QueuedOrderStatus.SUBMITTED.value,
                        "partially_filled": QueuedOrderStatus.PARTIALLY_FILLED.value,
                    },
                )

        await db.commit()
        return reconciled

    @staticmethod
    async def get_queue_status(db: AsyncSession) -> Dict[str, Any]:
        stats_result = await db.execute(text("""
            SELECT status, COUNT(*) AS count,
                   MIN(queued_at) AS oldest_order,
                   MAX(queued_at) AS newest_order
            FROM trade_queue
            WHERE status IN (
                'queued', 'batched', 'executing', 'submitted',
                'partially_filled', 'partially_filled_terminal', 'reconciliation_required'
            )
            GROUP BY status
        """))
        stats = {
            row.status: {
                "count": row.count,
                "oldest_order": row.oldest_order.isoformat() if row.oldest_order else None,
                "newest_order": row.newest_order.isoformat() if row.newest_order else None,
            }
            for row in stats_result.fetchall()
        }

        windows_result = await db.execute(text("""
            SELECT scheduled_execution_at, COUNT(*) AS pending_orders
            FROM trade_queue
            WHERE status = 'queued'
            GROUP BY scheduled_execution_at
            ORDER BY scheduled_execution_at ASC
            LIMIT 5
        """))
        windows = [
            {
                "execution_time": row.scheduled_execution_at.isoformat(),
                "pending_orders": row.pending_orders,
            }
            for row in windows_result.fetchall()
        ]
        now = datetime.now(timezone.utc)
        return {
            "queue_statistics": stats,
            "next_batch_windows": windows,
            "current_time": now.isoformat(),
            "next_batch_in_seconds": (
                TradeQueueService._get_next_batch_window() - now
            ).total_seconds(),
        }

    @staticmethod
    async def cancel_queued_order(
        db: AsyncSession,
        queue_id: str,
        reason: str = "user_cancellation",
    ) -> bool:
        result = await db.execute(
            text("""
                UPDATE trade_queue
                SET status = :cancelled,
                    cancellation_reason = :reason,
                    cancelled_at = :cancelled_at
                WHERE id = CAST(:queue_id AS uuid)
                  AND status = :queued
            """),
            {
                "cancelled": QueuedOrderStatus.CANCELLED.value,
                "reason": reason,
                "cancelled_at": datetime.now(timezone.utc),
                "queue_id": queue_id,
                "queued": QueuedOrderStatus.QUEUED.value,
            },
        )
        await db.commit()
        return int(result.rowcount or 0) > 0
