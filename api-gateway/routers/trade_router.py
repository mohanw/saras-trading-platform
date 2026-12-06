"""
FastAPI routes for trading operations with broker integration
"""
import uuid
import os
from decimal import Decimal
from typing import List, Optional, Dict, Any, Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field, validator
from sqlalchemy import text, select, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from system.dependencies.enhanced_auth_deps import get_enhanced_current_user
from config.database import get_db

from brokers import (
    BrokerType, OrderType as BrokerOrderType, OrderSide, BrokerFactory, broker_manager
)
from models import (TransactionType, OrderType as ModelOrderType, TransactionStatus, Portfolio, Asset, TradingTransaction, UserBrokerConnection, PortfolioHolding)
from services.trading_service import TradingService
from services.broker_connection_service import BrokerConnectionService
from services.trade_execution_service import TradingExecutionService

# Create router
router = APIRouter(prefix="/trading", tags=["trading"])

# Pydantic models
class BrokerCredentials(BaseModel):
    broker_type: BrokerType
    api_key: str
    secret: str = Field(..., description="Secret key or access token")
    paper_trading: bool = True

class TradeOrder(BaseModel):
    portfolio_id: uuid.UUID
    asset_id: uuid.UUID
    symbol: str = Field(..., description="Trading symbol (e.g., AAPL, RELIANCE)")
    side: OrderSide
    quantity: Decimal = Field(..., gt=0)
    order_type: BrokerOrderType = BrokerOrderType.MARKET
    price: Optional[Decimal] = Field(None, gt=0)
    broker_name: str = Field(..., description="Name of the broker connection to use")
    notes: Optional[str] = None

class MarketDataRequest(BaseModel):
    symbols: List[str] = Field(..., min_items=1, max_items=50)
    broker_name: str

class HistoricalDataRequest(BaseModel):
    symbol: str
    period: str = Field("1m", pattern="^(1d|1w|1m|3m|6m|1y)$")
    broker_name: str

class APIResponse(BaseModel):
    success: bool
    data: Optional[Any] = None
    message: Optional[str] = None
    error: Optional[str] = None

# Broker management endpoints
@router.post("/brokers/connect", response_model=APIResponse)
async def connect_broker(
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    credentials: BrokerCredentials,
    broker_name: str = Query(..., min_length=2, max_length=50, description="Unique name for this broker connection"),
    db: AsyncSession = Depends(get_db),
):
    """Create a persisted, user-owned broker connection."""
    user_id = uuid.UUID(str(current_user["id"]))
    existing = await BrokerConnectionService.get_connection_by_alias(db, user_id, broker_name)
    if existing:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Broker connection alias already exists")

    connection = UserBrokerConnection(
        user_id=user_id,
        broker_type=str(getattr(credentials.broker_type, "value", credentials.broker_type)).lower(),
        alias=broker_name,
        api_key=credentials.api_key,
        api_secret=credentials.secret,
        credentials={"api_key": credentials.api_key, "api_secret": credentials.secret},
        paper_trading=credentials.paper_trading,
        status="active",
        connection_metadata={"created_via": "trading_router"},
    )
    db.add(connection)
    try:
        await db.flush()
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        account_info = await broker.get_account_info()
        await db.commit()
        await db.refresh(connection)
    except Exception:
        await db.rollback()
        raise

    return APIResponse(
        success=True,
        data={
            "broker_name": connection.alias,
            "connection_id": str(connection.id),
            "paper_trading": connection.paper_trading,
            "account_info": account_info,
        },
        message=f"Successfully connected to {connection.broker_type} broker",
    )


@router.get("/brokers", response_model=APIResponse)
async def list_brokers(
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """List persisted broker connections belonging to the authenticated user."""
    connections = await BrokerConnectionService.list_connections(db, current_user["id"])
    results = []
    for connection in connections:
        try:
            broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
            health = await broker.health_check()
            results.append({
                "name": connection.alias,
                "broker_type": connection.broker_type,
                "paper_trading": connection.paper_trading,
                "status": "connected" if health else "degraded",
                "health": health,
            })
        except Exception as exc:
            results.append({
                "name": connection.alias,
                "broker_type": connection.broker_type,
                "paper_trading": connection.paper_trading,
                "status": "error",
                "health": None,
                "error": type(exc).__name__,
            })
    return APIResponse(success=True, data=results)


@router.delete("/brokers/{broker_name}", response_model=APIResponse)
async def disconnect_broker(
    broker_name: str,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Remove the user's persisted broker connection and runtime session."""
    connection = await BrokerConnectionService.require_active_connection(
        db, current_user["id"], broker_name
    )
    connection_name = BrokerConnectionService.connection_name(connection)
    if broker_manager.get_broker(connection_name):
        await broker_manager.remove_broker(connection_name)
    await db.delete(connection)
    await db.commit()
    return APIResponse(success=True, data={"broker_name": broker_name}, message="Broker connection removed")


# Account information endpoints
@router.get("/account/{broker_name}", response_model=APIResponse)
async def get_account_info(
    broker_name: str,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Get broker account information"""
    try:
        connection = await BrokerConnectionService.require_active_connection(db, current_user['id'], broker_name)
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        
        if not broker:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Broker connection not found"
            )
        
        account_info = await broker.get_account_info()
        return APIResponse(success=True, data=account_info)
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch account info: {str(e)}"
        )

@router.post("/historical-data", response_model=APIResponse)
async def get_historical_data(
    request: HistoricalDataRequest,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Get historical price data"""
    try:
        connection = await BrokerConnectionService.require_active_connection(db, current_user['id'], request.broker_name)
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        
        if not broker:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Broker connection not found"
            )
        
        # Skip cache for now - placeholder
        cached_data = None
        
        historical_data = await broker.get_historical_data(request.symbol, request.period)
        
        # Convert Decimal to float for JSON serialization
        serialized_data = []
        for item in historical_data:
            serialized_item = {}
            for k, v in item.items():
                if isinstance(v, Decimal):
                    serialized_item[k] = float(v)
                else:
                    serialized_item[k] = v
            serialized_data.append(serialized_item)
        
        # Skip cache for now - placeholder
        
        return APIResponse(success=True, data=serialized_data)
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch historical data: {str(e)}"
        )

# Transaction history endpoints
@router.get("/transactions", response_model=APIResponse)
async def get_user_transactions(
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    transaction_type: str = Query(None, description="Filter by transaction type"),
    start_date: str = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: str = Query(None, description="End date (YYYY-MM-DD)")
):
    """Get user's trading transactions with comprehensive filtering"""
    try:

        user_id = str(current_user["id"])

        # Build dynamic query
        where_conditions = ["tt.user_id = :user_id"]
        query_params = {"user_id": user_id, "limit": limit, "offset": offset}

        if transaction_type:
            where_conditions.append("tt.transaction_type = :transaction_type")
            query_params["transaction_type"] = transaction_type

        if start_date:
            where_conditions.append("DATE(tt.transaction_date) >= :start_date")
            query_params["start_date"] = start_date

        if end_date:
            where_conditions.append("DATE(tt.transaction_date) <= :end_date")
            query_params["end_date"] = end_date

        where_clause = " AND ".join(where_conditions)

        result = await db.execute(text(f"""
            SELECT
                tt.id,
                tt.transaction_type,
                tt.quantity,
                tt.filled_quantity,
                tt.average_fill_price,
                tt.reserved_cash,
                tt.price_per_unit,
                tt.total_amount,
                tt.fees,
                tt.net_amount,
                tt.broker_order_id,
                tt.order_type,
                tt.notes,
                tt.status,
                tt.transaction_date,
                a.symbol,
                a.name as asset_name,
                p.name as portfolio_name,
                ser.id as execution_run_id,
                usi.id as investment_id,
                s.name as smallcase_name
            FROM trading_transactions tt
            LEFT JOIN assets a ON tt.asset_id = a.id
            LEFT JOIN portfolios p ON tt.portfolio_id = p.id
            LEFT JOIN smallcase_execution_runs ser ON tt.execution_run_id = ser.id
            LEFT JOIN user_smallcase_investments usi ON ser.investment_id = usi.id
            LEFT JOIN smallcases s ON usi.smallcase_id = s.id
            WHERE {where_clause}
            ORDER BY tt.transaction_date DESC
            LIMIT :limit OFFSET :offset
        """), query_params)

        transactions = []
        for row in result.fetchall():
            transactions.append({
                "id": str(row.id),
                "transactionType": row.transaction_type,
                "symbol": row.symbol,
                "assetName": row.asset_name,
                "quantity": float(row.quantity),
                "filledQuantity": float(row.filled_quantity or 0),
                "averageFillPrice": float(row.average_fill_price) if row.average_fill_price else None,
                "reservedCash": float(row.reserved_cash or 0),
                "pricePerUnit": float(row.price_per_unit),
                "totalAmount": float(row.total_amount),
                "fees": float(row.fees),
                "netAmount": float(row.net_amount),
                "brokerOrderId": row.broker_order_id,
                "orderType": row.order_type,
                "notes": row.notes,
                "status": row.status,
                "transactionDate": row.transaction_date.isoformat(),
                "portfolioName": row.portfolio_name,
                "executionRunId": str(row.execution_run_id) if row.execution_run_id else None,
                "investmentId": str(row.investment_id) if row.investment_id else None,
                "smallcaseName": row.smallcase_name
            })

        # Get total count for pagination
        count_result = await db.execute(text(f"""
            SELECT COUNT(*) as total
            FROM trading_transactions tt
            WHERE {where_clause}
        """), query_params)
        total_count = count_result.scalar()

        return APIResponse(
            success=True,
            data={
                "transactions": transactions,
                "pagination": {
                    "total": total_count,
                    "limit": limit,
                    "offset": offset,
                    "hasMore": offset + limit < total_count
                }
            }
        )

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch transactions: {str(e)}"
        )

@router.get("/transactions/{transaction_id}", response_model=APIResponse)
async def get_transaction_detail(
    transaction_id: uuid.UUID,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
):
    """Get detailed transaction information"""
    try:
        transaction = await TradingService.get_transaction_by_id(transaction_id, uuid.UUID(str(current_user['id'])))
        
        if not transaction:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Transaction not found"
            )
        
        return APIResponse(success=True, data=transaction)
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch transaction details: {str(e)}"
        )

@router.get("/stats", response_model=APIResponse)
async def get_trading_stats(
    portfolio_id: Optional[uuid.UUID] = Query(None),
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
):
    """Get trading statistics"""
    try:
        # Placeholder for now - return basic stats
        stats = {"total_trades": 0, "total_volume": 0, "profit_loss": 0}
        return APIResponse(success=True, data=stats)
    
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch trading stats: {str(e)}"
        )

@router.get("/recent-activity", response_model=APIResponse)
async def get_recent_activity(
    limit: int = Query(10, ge=1, le=50),
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
):
    """Get recent trading activity"""
    try:
        # Placeholder for now - return empty list
        activity = []
        return APIResponse(success=True, data=activity)
    
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch recent activity: {str(e)}"
        )

# Portfolio sync endpoints
@router.post("/sync-positions/{broker_name}/{portfolio_id}", response_model=APIResponse)
async def sync_positions_to_portfolio(
    broker_name: str,
    portfolio_id: uuid.UUID,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Sync broker positions to portfolio holdings"""
    try:
        portfolio_result = await db.execute(
            select(Portfolio.id).where(
                Portfolio.id == portfolio_id,
                Portfolio.user_id == uuid.UUID(str(current_user["id"])),
            )
        )
        if portfolio_result.scalar_one_or_none() is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Portfolio not found")
        connection = await BrokerConnectionService.require_active_connection(db, current_user['id'], broker_name)
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        
        if not broker:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Broker connection not found"
            )
        
        # Get positions from broker
        positions = await broker.get_positions()
        
        # Sync to database portfolio
        # This would require additional service methods to sync positions
        # For now, return the positions that would be synced
        
        sync_data = []
        for position in positions:
            sync_data.append({
                "symbol": position.symbol,
                "quantity": float(position.quantity),
                "avg_price": float(position.avg_price),
                "market_value": float(position.market_value),
                "unrealized_pnl": float(position.unrealized_pnl)
            })
        
        return APIResponse(
            success=True,
            data=sync_data,
            message=f"Found {len(sync_data)} positions to sync"
        )
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to sync positions: {str(e)}"
        )

# Helper functions
def _map_broker_order_type_to_model(broker_order_type: BrokerOrderType) -> ModelOrderType:
    """Map broker order type to our model order type"""
    mapping = {
        BrokerOrderType.MARKET: ModelOrderType.MARKET,
        BrokerOrderType.LIMIT: ModelOrderType.LIMIT,
        BrokerOrderType.STOP: ModelOrderType.STOP,
        BrokerOrderType.STOP_LIMIT: ModelOrderType.STOP_LIMIT
    }
    return mapping.get(broker_order_type, ModelOrderType.MARKET)

# Webhook endpoint for broker notifications (if supported)
@router.post("/webhooks/{broker_name}", response_model=APIResponse)
async def broker_webhook(
    broker_name: str,
    webhook_data: dict,
    # current_user_id: uuid.UUID = Depends(get_current_user_id)  # Placeholder - no auth for now
):
    """Handle broker webhook notifications"""
    try:
        # This is a placeholder for broker webhook handling
        # Each broker would have its own webhook format
        
        # Log webhook data for debugging
        import logging
        logging.info(f"Received webhook from {broker_name}: {webhook_data}")
        
        return APIResponse(
            success=True,
            message="Webhook received successfully"
        )
    
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to process webhook: {str(e)}"
        )

# Health check for trading service
@router.get("/health", response_model=APIResponse)
async def trading_health_check():
    """Trading service health check"""
    try:
        active_brokers = len(broker_manager.list_brokers())
        
        return APIResponse(
            success=True,
            data={
                "active_brokers": active_brokers,
                "supported_brokers": ["zerodha", "alpaca"]
            },
            message="Trading service is healthy"
        )
    
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Trading service health check failed: {str(e)}"
        )

@router.get("/positions/{broker_name}", response_model=APIResponse)
async def get_positions(
    broker_name: str,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Get current positions from broker"""
    try:
        connection = await BrokerConnectionService.require_active_connection(db, current_user['id'], broker_name)
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        
        if not broker:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Broker connection not found"
            )
        
        positions = await broker.get_positions()
        
        positions_data = [
            {
                "symbol": pos.symbol,
                "quantity": float(pos.quantity),
                "avg_price": float(pos.avg_price),
                "market_value": float(pos.market_value),
                "unrealized_pnl": float(pos.unrealized_pnl)
            }
            for pos in positions
        ]
        
        return APIResponse(success=True, data=positions_data)
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch positions: {str(e)}"
        )

@router.get("/balance/{broker_name}", response_model=APIResponse)
async def get_balance(
    broker_name: str,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Get account balance from broker"""
    try:
        connection = await BrokerConnectionService.require_active_connection(db, current_user['id'], broker_name)
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        
        if not broker:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Broker connection not found"
            )
        
        balance = await broker.get_balance()
        
        # Convert Decimal to float for JSON serialization
        balance_data = {k: float(v) for k, v in balance.items()}
        
        return APIResponse(success=True, data=balance_data)
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch balance: {str(e)}"
        )

# Trading endpoints
@router.post("/orders", response_model=APIResponse, status_code=status.HTTP_201_CREATED)
async def place_order(
    order: TradeOrder,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """
    Persist an authenticated order intent before broker submission.

    This route deliberately does not mark an order as filled. Broker-confirmed
    fill processing and portfolio ledger updates are handled by reconciliation.
    """
    user_id = uuid.UUID(str(current_user["id"]))

    # Validate ownership before resolving or using any broker credentials.
    portfolio_result = await db.execute(
        select(Portfolio).where(
            Portfolio.id == order.portfolio_id,
            Portfolio.user_id == user_id,
        ).with_for_update()
    )
    portfolio = portfolio_result.scalar_one_or_none()
    if portfolio is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Portfolio not found")

    asset_result = await db.execute(
        select(Asset).where(Asset.id == order.asset_id, Asset.is_active.is_(True))
    )
    asset = asset_result.scalar_one_or_none()
    if asset is None or asset.symbol.upper() != order.symbol.upper():
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Asset is inactive or symbol does not match the selected asset")

    connection = await BrokerConnectionService.require_active_connection(
        db, user_id, order.broker_name
    )
    expected_paper = portfolio.trading_mode != "live"
    if bool(connection.paper_trading) != expected_paper:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Broker connection environment does not match the portfolio trading mode",
        )

    if not connection.paper_trading and os.getenv("ENABLE_LIVE_TRADING", "false").lower() != "true":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Live trading is disabled by the platform. Set ENABLE_LIVE_TRADING=true only after completing live-trading approval checks.",
        )

    broker, _ = await BrokerConnectionService.ensure_broker_session(connection)

    # A pending transaction requires a non-zero reference price. For market
    # orders, obtain a current broker quote; never substitute a fabricated price.
    reference_price = order.price
    if reference_price is None:
        quote = await broker.get_market_data(order.symbol)
        quote_price = quote.get("last_price") or quote.get("ask_price") or quote.get("bid_price")
        if quote_price is None or Decimal(str(quote_price)) <= 0:
            raise HTTPException(status_code=status.HTTP_424_FAILED_DEPENDENCY, detail="A valid broker quote is unavailable; order was not submitted")
        reference_price = Decimal(str(quote_price))

    quantity = Decimal(str(order.quantity))
    if connection.broker_type.lower() == "zerodha" and quantity != quantity.to_integral_value():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Zerodha equity orders require whole-unit quantities; fractional quantities are not submitted.",
        )
    total_amount = quantity * reference_price
    transaction_type = TransactionType.BUY if order.side == OrderSide.BUY else TransactionType.SELL

    # Portfolio-level buying-power and position checks are enforced before
    # sending any request to the broker. Broker-side controls remain mandatory.
    reserved_cash = Decimal("0")
    if transaction_type == TransactionType.BUY:
        available_cash = Decimal(str(portfolio.cash_balance or 0))
        if available_cash < total_amount:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Insufficient portfolio cash balance")
        # Reserve the full estimated notional while the order is working.
        # Reconciliation consumes actual fill value and releases unused reserve.
        portfolio.cash_balance = available_cash - total_amount
        reserved_cash = total_amount
    else:
        holding_result = await db.execute(
            select(PortfolioHolding).where(
                PortfolioHolding.portfolio_id == portfolio.id,
                PortfolioHolding.asset_id == asset.id,
            ).with_for_update()
        )
        holding = holding_result.scalar_one_or_none()
        available_quantity = Decimal(str(holding.quantity)) if holding else Decimal("0")
        outstanding_result = await db.execute(
            select(func.coalesce(
                func.sum(TradingTransaction.quantity - TradingTransaction.filled_quantity),
                0,
            )).where(
                TradingTransaction.portfolio_id == portfolio.id,
                TradingTransaction.asset_id == asset.id,
                TradingTransaction.transaction_type == TransactionType.SELL,
                TradingTransaction.status.in_([TransactionStatus.PENDING, TransactionStatus.PARTIAL]),
            )
        )
        outstanding_sell_quantity = Decimal(str(outstanding_result.scalar_one() or 0))
        if available_quantity - outstanding_sell_quantity < quantity:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Insufficient unreserved portfolio position quantity")
    estimated_fees = Decimal("0")
    net_amount = total_amount + estimated_fees if transaction_type == TransactionType.BUY else total_amount - estimated_fees

    transaction = TradingTransaction(
        user_id=user_id,
        portfolio_id=portfolio.id,
        asset_id=asset.id,
        broker_connection_id=connection.id,
        transaction_type=transaction_type,
        quantity=quantity,
        filled_quantity=Decimal("0"),
        reserved_cash=reserved_cash,
        price_per_unit=reference_price,
        total_amount=total_amount,
        fees=estimated_fees,
        net_amount=net_amount,
        order_type=_map_broker_order_type_to_model(order.order_type),
        notes=order.notes,
        status=TransactionStatus.PENDING,
    )
    db.add(transaction)
    await db.commit()
    await db.refresh(transaction)

    try:
        submission = await TradingExecutionService.submit_order(
            session=db,
            transaction=transaction,
            broker=broker,
            submission_payload={
                "symbol": asset.symbol,
                "side": order.side,
                "quantity": quantity,
                "order_type": order.order_type,
                "price": order.price,
            },
        )
        broker_order_id = submission.broker_order_id
    except Exception as exc:
        # A network timeout may occur after broker acceptance. Keep the durable
        # intent pending and require reconciliation; never blindly retry it.
        transaction.notes = (
            (transaction.notes or "") +
            f" | SUBMISSION_OUTCOME_UNKNOWN: {type(exc).__name__}"
        ).strip(" |")
        await db.commit()
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Broker submission outcome is unknown. Do not resubmit automatically. Reference transaction {transaction.id} for reconciliation.",
        ) from exc

    transaction.broker_order_id = str(broker_order_id) if broker_order_id else None
    transaction.external_transaction_id = str(broker_order_id) if broker_order_id else None
    await db.commit()
    await db.refresh(transaction)

    return APIResponse(
        success=True,
        data={
            "transaction_id": str(transaction.id),
            "broker_order_id": transaction.broker_order_id,
            "symbol": asset.symbol,
            "side": str(getattr(order.side, "value", order.side)),
            "quantity": float(quantity),
            "status": str(getattr(transaction.status, "value", transaction.status)),
            "reference_price": float(reference_price),
            "execution_mode": "paper" if connection.paper_trading else "live",
        },
        message="Order intent persisted and submitted to the selected broker. Final execution status is pending broker reconciliation.",
    )

@router.get("/orders/{broker_name}/{order_id}", response_model=APIResponse)
async def get_order_status(
    broker_name: str,
    order_id: str,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Return broker status only for an order owned by the authenticated user."""
    user_id = uuid.UUID(str(current_user["id"]))
    result = await db.execute(
        select(TradingTransaction, UserBrokerConnection)
        .join(UserBrokerConnection, TradingTransaction.broker_connection_id == UserBrokerConnection.id)
        .where(
            TradingTransaction.user_id == user_id,
            TradingTransaction.broker_order_id == order_id,
            UserBrokerConnection.alias == broker_name,
            UserBrokerConnection.user_id == user_id,
        )
    )
    row = result.first()
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")

    transaction, connection = row
    broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
    broker_order = await broker.get_order_status(order_id)
    transaction = await TradingExecutionService.reconcile_order(
        session=db,
        transaction_id=transaction.id,
        broker_order=broker_order,
    )
    return APIResponse(success=True, data={
        "transaction_id": str(transaction.id),
        "order_id": str(broker_order.order_id),
        "symbol": broker_order.symbol,
        "side": str(getattr(broker_order.side, "value", broker_order.side)),
        "quantity": float(broker_order.quantity),
        "order_type": str(getattr(broker_order.order_type, "value", broker_order.order_type)),
        "status": str(getattr(transaction.status, "value", transaction.status)),
        "price": float(broker_order.price) if broker_order.price else None,
        "filled_quantity": float(transaction.filled_quantity or 0),
        "average_fill_price": float(transaction.average_fill_price) if transaction.average_fill_price else None,
        "fees": float(transaction.fees or 0),
    })


@router.delete("/orders/{broker_name}/{order_id}", response_model=APIResponse)
async def cancel_order(
    broker_name: str,
    order_id: str,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Cancel only an order that belongs to the authenticated user."""
    user_id = uuid.UUID(str(current_user["id"]))
    result = await db.execute(
        select(TradingTransaction, UserBrokerConnection)
        .join(UserBrokerConnection, TradingTransaction.broker_connection_id == UserBrokerConnection.id)
        .where(
            TradingTransaction.user_id == user_id,
            TradingTransaction.broker_order_id == order_id,
            UserBrokerConnection.alias == broker_name,
            UserBrokerConnection.user_id == user_id,
        )
    )
    row = result.first()
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")

    _, connection = row
    broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
    cancelled = await broker.cancel_order(order_id)
    if not cancelled:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Broker did not confirm cancellation")
    return APIResponse(success=True, data={"broker_order_id": order_id}, message="Cancellation request accepted by broker; final state requires reconciliation")


# Market data endpoints
@router.post("/market-data", response_model=APIResponse)
async def get_market_data(
    request: MarketDataRequest,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Get real-time market data"""
    try:
        connection = await BrokerConnectionService.require_active_connection(db, current_user['id'], request.broker_name)
        broker, _ = await BrokerConnectionService.ensure_broker_session(connection)
        
        if not broker:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Broker connection not found"
            )
        
        # Skip cache for now - placeholder
        cached_data = None
        
        market_data = {}
        for symbol in request.symbols:
            try:
                data = await broker.get_market_data(symbol)
                # Convert Decimal to float for JSON serialization
                market_data[symbol] = {
                    k: (float(v) if isinstance(v, Decimal) else v)
                    for k, v in data.items()
                }
            except Exception as e:
                market_data[symbol] = {"error": str(e)}
        
        # Skip cache for now - placeholder
        
        return APIResponse(success=True, data=market_data)
    
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to fetch market data: {str(e)}"
        )

@router.get("/portfolios/{portfolio_id}/trades", response_model=APIResponse)
async def get_portfolio_trades(
    portfolio_id: uuid.UUID,
    current_user: Annotated[Dict[str, Any], Depends(get_enhanced_current_user)],
    db: AsyncSession = Depends(get_db),
):
    """Get trades for a specific portfolio"""
    result = await db.execute(
        select(TradingTransaction).options(selectinload(TradingTransaction.asset)).where(
            TradingTransaction.portfolio_id == portfolio_id,
            TradingTransaction.user_id == uuid.UUID(str(current_user["id"])),
        ).order_by(TradingTransaction.transaction_date.desc()).limit(100)
    )
    trades = [
        {
            "id": str(tx.id),
            "symbol": tx.asset.symbol if tx.asset else None,
            "side": str(getattr(tx.transaction_type, "value", tx.transaction_type)).upper(),
            "quantity": float(tx.quantity),
            "filledQuantity": float(tx.filled_quantity or 0),
            "averageFillPrice": float(tx.average_fill_price) if tx.average_fill_price else None,
            "reservedCash": float(tx.reserved_cash or 0),
            "price": float(tx.price_per_unit),
            "total": float(tx.total_amount),
            "status": str(getattr(tx.status, "value", tx.status)).upper(),
            "createdAt": tx.transaction_date.isoformat() if tx.transaction_date else None,
            "brokerOrderId": tx.broker_order_id,
        }
        for tx in result.scalars().all()
    ]
    return APIResponse(success=True, data=trades)
