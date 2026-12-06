"""Smoke-test the execution migrations against a disposable PostgreSQL database.

This deliberately uses a throwaway database and never reads a staging or
production connection string. The current ORM metadata creates the baseline
application tables; the checked-in SQL migrations are then applied in order.
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

import asyncpg
from sqlalchemy.ext.asyncio import create_async_engine

# Import the app to register all SQLAlchemy models with Base.metadata.
import main  # noqa: F401
from config.database import Base


MIGRATIONS = (
    "20261206_add_partial_transaction_status.sql",
    "20261206_add_cumulative_fill_tracking.sql",
    "20261206_phase3_trade_queue_safety.sql",
)


async def main_async() -> None:
    base_url = os.environ["DATABASE_URL"]
    admin_url = base_url.replace("postgresql+asyncpg://", "postgresql://", 1)
    if admin_url == base_url:
        raise RuntimeError("DATABASE_URL must use the postgresql+asyncpg scheme")

    admin = await asyncpg.connect(admin_url)
    try:
        exists = await admin.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = 'saras_migration_smoke'"
        )
        if exists:
            await admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = 'saras_migration_smoke' AND pid <> pg_backend_pid()"
            )
            await admin.execute('DROP DATABASE "saras_migration_smoke"')
        await admin.execute('CREATE DATABASE "saras_migration_smoke"')
    finally:
        await admin.close()

    smoke_url = admin_url.rsplit("/", 1)[0] + "/saras_migration_smoke"
    smoke_async_url = base_url.rsplit("/", 1)[0] + "/saras_migration_smoke"
    engine = create_async_engine(smoke_async_url)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

        conn = await asyncpg.connect(smoke_url)
        try:
            migration_dir = Path(__file__).resolve().parents[1] / "migrations"
            for filename in MIGRATIONS:
                sql = (migration_dir / filename).read_text(encoding="utf-8")
                await conn.execute(sql)

            columns = await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'trading_transactions'"
            )
            column_names = {row["column_name"] for row in columns}
            required = {"filled_quantity", "average_fill_price", "reserved_cash"}
            missing = required - column_names
            if missing:
                raise AssertionError(f"Missing transaction columns after migration: {sorted(missing)}")

            queue_exists = await conn.fetchval(
                "SELECT to_regclass('public.trade_queue') IS NOT NULL"
            )
            if not queue_exists:
                raise AssertionError("trade_queue table was not created")

            index_exists = await conn.fetchval(
                "SELECT to_regclass('public.ux_trade_queue_execution_order_active') IS NOT NULL"
            )
            if not index_exists:
                raise AssertionError("Active execution-order uniqueness index was not created")
        finally:
            await conn.close()
    finally:
        await engine.dispose()

    print("Execution migrations applied successfully to disposable PostgreSQL database.")


if __name__ == "__main__":
    asyncio.run(main_async())
